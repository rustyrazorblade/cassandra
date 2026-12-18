/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.utils.memory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

/**
 * Flush-selection policy for arena-backed memtables (Phase 1b, decision DIR-3).
 *
 * The policy is pure.  It reads a snapshot of the live memtables and returns the memtables to flush.  It holds
 * no state and it applies no side effects.  The caller applies the decisions and frees the memory.  This keeps
 * the policy easy to test in isolation, apart from the arena and the real memtable.
 *
 * Selection is deterministic for a given iteration order of {@code live}.  Ties in victim selection resolve to
 * the candidate the iterator yields first, so the caller must pass an ordered collection (a {@code List}, not a
 * {@code HashSet}) for a stable result.  The real memtable pool iterates an ordered structure.
 *
 * Memory is measured in base units (BASE_SIZE segments), not bytes.  A memtable holds a whole number of units.
 * Pressure is the count of free units, which is one number for any mix of segment sizes.
 *
 * There are three triggers, in priority order:
 * <ol>
 *   <li>IDLE — a memtable has had no write within {@code idleFlushTimeoutNanos}.  This reclaims the space of a
 *       table that went quiet.  It is the make-room lever.</li>
 *   <li>MAX_AGE — a memtable holds data older than {@code maxDataAgeNanos}.  This bounds staleness and
 *       commitlog retention.</li>
 *   <li>PRESSURE — free units are below the low watermark.  This is the safety net.  It flushes victims, one at
 *       a time, until free units recover above the watermark.  The victim is chosen by {@code pressureVictim}.</li>
 * </ol>
 *
 * A timeout of 0 disables the IDLE trigger.  A max age of 0 disables the MAX_AGE trigger.  With both off, only
 * the watermark fires, so the policy matches today's pressure-only behaviour.
 */
public class FlushPolicy
{
    /** Why a memtable was selected for flush. */
    public enum Trigger { IDLE, MAX_AGE, PRESSURE }

    /** Which memtable the pressure trigger flushes when free units are low. */
    public enum PressureVictim
    {
        /** The memtable written to least recently.  Flushes the freeloader, keeps the busy table's room. */
        LEAST_RECENTLY_WRITTEN,
        /** The memtable holding the most units.  Frees the most per flush. */
        MOST_SEGMENTS,
        /** The memtable holding the oldest data. */
        OLDEST_DATA
    }

    /** A read-only view of one live memtable, enough for the policy to decide. */
    public interface Candidate
    {
        /** Wall/virtual time of the most recent write, in nanoseconds. */
        long lastWriteNanos();

        /** Wall/virtual time of the oldest write still held, in nanoseconds. */
        long oldestWriteNanos();

        /** Base units the memtable holds now. */
        long unitsHeld();
    }

    /** One selection: the memtable and the trigger that chose it. */
    public static final class Decision
    {
        public final Candidate candidate;
        public final Trigger trigger;

        Decision(Candidate candidate, Trigger trigger)
        {
            this.candidate = candidate;
            this.trigger = trigger;
        }
    }

    private final long idleFlushTimeoutNanos;  // 0 disables IDLE
    private final long maxDataAgeNanos;        // 0 disables MAX_AGE
    private final double freeUnitLowWatermark; // fraction of maxUnits; PRESSURE fires below it
    private final PressureVictim pressureVictim;

    public FlushPolicy(long idleFlushTimeoutNanos,
                       long maxDataAgeNanos,
                       double freeUnitLowWatermark,
                       PressureVictim pressureVictim)
    {
        if (freeUnitLowWatermark < 0.0 || freeUnitLowWatermark >= 1.0)
            throw new IllegalArgumentException("freeUnitLowWatermark must be in [0.0, 1.0): " + freeUnitLowWatermark);
        this.idleFlushTimeoutNanos = idleFlushTimeoutNanos;
        this.maxDataAgeNanos = maxDataAgeNanos;
        this.freeUnitLowWatermark = freeUnitLowWatermark;
        this.pressureVictim = pressureVictim;
    }

    /**
     * Select the memtables to flush now.
     *
     * @param live      the live memtables
     * @param nowNanos  the current time
     * @param usedUnits base units held across all live memtables
     * @param maxUnits  base-unit capacity of the pool; must be positive
     * @return the flush decisions; empty if none
     * @throws IllegalArgumentException if {@code maxUnits <= 0}
     */
    public List<Decision> select(Collection<? extends Candidate> live, long nowNanos, long usedUnits, long maxUnits)
    {
        if (maxUnits <= 0)
            throw new IllegalArgumentException("maxUnits must be positive: " + maxUnits);
        List<Decision> out = new ArrayList<>();
        Set<Candidate> chosen = Collections.newSetFromMap(new IdentityHashMap<>());
        long freed = 0;

        // 1. Proactive triggers.  IDLE takes priority over MAX_AGE for the reported reason.
        for (Candidate c : live)
        {
            if (idleFlushTimeoutNanos > 0 && nowNanos - c.lastWriteNanos() >= idleFlushTimeoutNanos)
            {
                out.add(new Decision(c, Trigger.IDLE));
                chosen.add(c);
                freed += c.unitsHeld();
            }
            else if (maxDataAgeNanos > 0 && nowNanos - c.oldestWriteNanos() >= maxDataAgeNanos)
            {
                out.add(new Decision(c, Trigger.MAX_AGE));
                chosen.add(c);
                freed += c.unitsHeld();
            }
        }

        // 2. Pressure backstop.  Flush victims until free units recover above the watermark.
        long lowThreshold = (long) Math.ceil(freeUnitLowWatermark * maxUnits);
        while (maxUnits - (usedUnits - freed) < lowThreshold)
        {
            Candidate victim = pickVictim(live, chosen);
            if (victim == null)
                break; // nothing left that can free a unit
            out.add(new Decision(victim, Trigger.PRESSURE));
            chosen.add(victim);
            freed += victim.unitsHeld();
        }
        return out;
    }

    private Candidate pickVictim(Collection<? extends Candidate> live, Set<Candidate> chosen)
    {
        Candidate best = null;
        for (Candidate c : live)
        {
            if (chosen.contains(c) || c.unitsHeld() == 0)
                continue; // already flushing, or holds nothing to reclaim
            if (best == null)
            {
                best = c;
                continue;
            }
            switch (pressureVictim)
            {
                case LEAST_RECENTLY_WRITTEN:
                    if (c.lastWriteNanos() < best.lastWriteNanos())
                        best = c;
                    break;
                case MOST_SEGMENTS:
                    if (c.unitsHeld() > best.unitsHeld())
                        best = c;
                    break;
                case OLDEST_DATA:
                    if (c.oldestWriteNanos() < best.oldestWriteNanos())
                        best = c;
                    break;
            }
        }
        return best;
    }
}
