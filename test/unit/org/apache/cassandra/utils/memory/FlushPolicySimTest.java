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
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.utils.memory.FlushPolicy.Candidate;
import org.apache.cassandra.utils.memory.FlushPolicy.Decision;
import org.apache.cassandra.utils.memory.FlushPolicy.PressureVictim;
import org.apache.cassandra.utils.memory.FlushPolicy.Trigger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * Layer-1 harness for the memtable flush policy (DIR-3).  It drives {@link FlushPolicy} over a virtual clock
 * with scripted per-table write patterns and asserts the outcome.  There is no arena, no SSTable, no cluster;
 * the harness exercises the selection logic alone so we can tune the knobs fast and cheaply.
 *
 * Memory is in base units.  One tick is one virtual second.  An active table adds {@code unitsPerTick} to its
 * memtable each tick and stamps its last-write time; an idle table adds nothing, so its last-write time freezes.
 */
public class FlushPolicySimTest
{
    private static final long TICK = TimeUnit.SECONDS.toNanos(1);

    // ---- simulated table / memtable ------------------------------------------------------------------------

    static final class Table implements Candidate
    {
        final String name;
        final long activeFromNanos;
        final long activeUntilNanos;
        final long unitsPerTick;

        // live memtable state
        boolean hasMemtable;
        long unitsHeld;
        long oldestWriteNanos;
        long lastWriteNanos;

        // recorded metrics
        int idleFlushes;
        int ageFlushes;
        int pressureFlushes;
        long firstFlushNanos = -1;

        Table(String name, long activeFromNanos, long activeUntilNanos, long unitsPerTick)
        {
            this.name = name;
            this.activeFromNanos = activeFromNanos;
            this.activeUntilNanos = activeUntilNanos;
            this.unitsPerTick = unitsPerTick;
        }

        int totalFlushes()
        {
            return idleFlushes + ageFlushes + pressureFlushes;
        }

        public long lastWriteNanos()   { return lastWriteNanos; }
        public long oldestWriteNanos() { return oldestWriteNanos; }
        public long unitsHeld()        { return unitsHeld; }
    }

    static final class Result
    {
        final List<Table> tables;
        long minFreeUnits;
        boolean everExhausted;
        int idleFlushes;
        int ageFlushes;
        int pressureFlushes;
        String firstPressureVictim;

        Result(List<Table> tables, long maxUnits)
        {
            this.tables = tables;
            this.minFreeUnits = maxUnits;
        }
    }

    /** Run the scenario from t=0 to endNanos, stepping one tick, against a pool of maxUnits base units. */
    private static Result run(List<Table> tables, FlushPolicy policy, long endNanos, long maxUnits)
    {
        Result r = new Result(tables, maxUnits);
        for (long t = 0; t <= endNanos; t += TICK)
        {
            // apply writes for this tick
            for (Table tb : tables)
            {
                if (t >= tb.activeFromNanos && t < tb.activeUntilNanos)
                {
                    if (!tb.hasMemtable)
                    {
                        tb.hasMemtable = true;
                        tb.unitsHeld = 0;
                        tb.oldestWriteNanos = t;
                    }
                    tb.unitsHeld += tb.unitsPerTick;
                    tb.lastWriteNanos = t;
                }
            }

            // snapshot the live set
            long used = 0;
            List<Candidate> live = new ArrayList<>();
            for (Table tb : tables)
            {
                if (tb.hasMemtable)
                {
                    used += tb.unitsHeld;
                    live.add(tb);
                }
            }

            // decide and apply
            List<Decision> decisions = policy.select(live, t, used, maxUnits);
            long freed = 0;
            for (Decision d : decisions)
            {
                Table tb = (Table) d.candidate;
                freed += tb.unitsHeld;
                if (tb.firstFlushNanos < 0)
                    tb.firstFlushNanos = t;
                if (d.trigger == Trigger.IDLE)     { tb.idleFlushes++;     r.idleFlushes++; }
                if (d.trigger == Trigger.MAX_AGE)  { tb.ageFlushes++;      r.ageFlushes++; }
                if (d.trigger == Trigger.PRESSURE)
                {
                    tb.pressureFlushes++;
                    r.pressureFlushes++;
                    if (r.firstPressureVictim == null)
                        r.firstPressureVictim = tb.name;
                }
                tb.hasMemtable = false;
                tb.unitsHeld = 0;
            }

            long free = maxUnits - (used - freed);
            if (free < r.minFreeUnits)
                r.minFreeUnits = free;
            if (free < 0)
                r.everExhausted = true;
        }
        return r;
    }

    private static void report(String title, Result r, long maxUnits)
    {
        System.out.println("\n=== " + title + " (maxUnits=" + maxUnits + ") ===");
        System.out.println("min free units: " + r.minFreeUnits + "   exhausted: " + r.everExhausted);
        System.out.println("flushes  idle=" + r.idleFlushes + "  maxAge=" + r.ageFlushes
                           + "  pressure=" + r.pressureFlushes);
        System.out.printf("%-10s %6s %6s %8s %10s%n", "table", "idle", "age", "pressure", "firstT(s)");
        for (Table tb : r.tables)
        {
            String first = tb.firstFlushNanos < 0 ? "-" : Long.toString(tb.firstFlushNanos / TICK);
            System.out.printf("%-10s %6d %6d %8d %10s%n", tb.name, tb.idleFlushes, tb.ageFlushes,
                              tb.pressureFlushes, first);
        }
    }

    // ---- direct policy tests: pressure victim selection ----------------------------------------------------

    private static Candidate cand(final long last, final long oldest, final long units)
    {
        return new Candidate()
        {
            public long lastWriteNanos()   { return last; }
            public long oldestWriteNanos() { return oldest; }
            public long unitsHeld()        { return units; }
        };
    }

    // A triple where the least-recently-written, most-units, and oldest-data tables are all DISTINCT, so a
    // mutation that swaps two victim branches cannot pass.  free=70 < threshold=ceil(0.45*200)=90; each policy
    // flushes exactly one victim, because any single victim here frees >= 20 units and lifts free to >= 90.
    private static final Candidate LRW_PICK    = cand(10, 500, 20);   // least recent write
    private static final Candidate MOST_PICK   = cand(1000, 600, 90); // most units
    private static final Candidate OLDEST_PICK = cand(900, 5, 20);    // oldest data
    private static final List<Candidate> TRIPLE = Arrays.asList(LRW_PICK, MOST_PICK, OLDEST_PICK);
    private static final long TRIPLE_USED = 130;
    private static final long TRIPLE_MAX = 200;

    @Test
    public void pressureFlushesLeastRecentlyWritten()
    {
        FlushPolicy p = new FlushPolicy(0, 0, 0.45, PressureVictim.LEAST_RECENTLY_WRITTEN);
        List<Decision> d = p.select(TRIPLE, 2000, TRIPLE_USED, TRIPLE_MAX);
        assertEquals(1, d.size());
        assertSame(LRW_PICK, d.get(0).candidate);
        assertEquals(Trigger.PRESSURE, d.get(0).trigger);
    }

    @Test
    public void pressureFlushesMostSegments()
    {
        FlushPolicy p = new FlushPolicy(0, 0, 0.45, PressureVictim.MOST_SEGMENTS);
        List<Decision> d = p.select(TRIPLE, 2000, TRIPLE_USED, TRIPLE_MAX);
        assertEquals(1, d.size());
        assertSame(MOST_PICK, d.get(0).candidate);
    }

    @Test
    public void pressureFlushesOldestData()
    {
        FlushPolicy p = new FlushPolicy(0, 0, 0.45, PressureVictim.OLDEST_DATA);
        List<Decision> d = p.select(TRIPLE, 2000, TRIPLE_USED, TRIPLE_MAX);
        assertEquals(1, d.size());
        assertSame(OLDEST_PICK, d.get(0).candidate);
    }

    @Test
    public void selectRejectsNonPositiveMaxUnits()
    {
        FlushPolicy p = new FlushPolicy(0, 0, 0.10, PressureVictim.MOST_SEGMENTS);
        try
        {
            p.select(TRIPLE, 2000, 10, 0);
            org.junit.Assert.fail("expected IllegalArgumentException for maxUnits=0");
        }
        catch (IllegalArgumentException expected)
        {
            // expected
        }
    }

    @Test
    public void pressureFlushesUntilAboveWatermark()
    {
        // free=2, threshold=ceil(0.10*100)=10.  Each victim frees 5, so two flushes reach free=12.
        Candidate a = cand(10, 0, 5);
        Candidate b = cand(20, 0, 5);
        Candidate c = cand(30, 0, 5);
        FlushPolicy p = new FlushPolicy(0, 0, 0.10, PressureVictim.LEAST_RECENTLY_WRITTEN);
        List<Decision> d = p.select(Arrays.asList(a, b, c), 100, 98, 100);
        assertEquals(2, d.size());
        assertSame(a, d.get(0).candidate);
        assertSame(b, d.get(1).candidate);
    }

    @Test
    public void pressureStopsWhenNothingCanBeReclaimed()
    {
        // free below threshold, but every candidate holds 0 units.  Do not spin.
        Candidate a = cand(10, 0, 0);
        Candidate b = cand(20, 0, 0);
        FlushPolicy p = new FlushPolicy(0, 0, 0.10, PressureVictim.MOST_SEGMENTS);
        List<Decision> d = p.select(Arrays.asList(a, b), 100, 95, 100);
        assertTrue(d.isEmpty());
    }

    // ---- simulation tests ----------------------------------------------------------------------------------

    @Test
    public void noKnobsAndRoomToSpareProducesNoFlushes()
    {
        List<Table> tables = new ArrayList<>();
        for (int i = 0; i < 4; i++)
            tables.add(new Table("t" + i, 0, TimeUnit.SECONDS.toNanos(10), 1));
        // idle off, age off, watermark 0 -> pressure never fires; workload fits easily.
        FlushPolicy p = new FlushPolicy(0, 0, 0.0, PressureVictim.LEAST_RECENTLY_WRITTEN);
        Result r = run(tables, p, TimeUnit.SECONDS.toNanos(60), 1_000);
        report("no knobs, room to spare", r, 1_000);
        assertEquals(0, r.idleFlushes + r.ageFlushes + r.pressureFlushes);
        assertFalse(r.everExhausted);
    }

    @Test
    public void idleReclaimFlushesFreeloadersBeforeEarners()
    {
        // 3 busy tables write for the whole run; 7 quiet tables write for the first 10s then go idle.
        List<Table> tables = new ArrayList<>();
        List<Table> busy = new ArrayList<>();
        List<Table> quiet = new ArrayList<>();
        long end = TimeUnit.SECONDS.toNanos(120);
        for (int i = 0; i < 3; i++)
        {
            Table t = new Table("busy" + i, 0, end + TICK, 1);
            tables.add(t);
            busy.add(t);
        }
        for (int i = 0; i < 7; i++)
        {
            Table t = new Table("quiet" + i, 0, TimeUnit.SECONDS.toNanos(10), 1);
            tables.add(t);
            quiet.add(t);
        }
        // idle timeout 20s; watermark 0.10; LRW victim.
        FlushPolicy p = new FlushPolicy(TimeUnit.SECONDS.toNanos(20), 0, 0.10, PressureVictim.LEAST_RECENTLY_WRITTEN);
        Result r = run(tables, p, end, 150);
        report("idle reclaim: freeloaders before earners", r, 150);

        assertFalse("pool must never exhaust", r.everExhausted);
        // The pool must actually be stressed (min free approaches the 15-unit watermark), not comfortably idle,
        // and must never go negative.  A band, not just >= 0, so an under- or over-flush regression shows.
        assertTrue("pool was not stressed; pressure never engaged (min free " + r.minFreeUnits + ")",
                   r.minFreeUnits <= 30);
        assertTrue("min free went below zero (" + r.minFreeUnits + ")", r.minFreeUnits >= 0);

        // every quiet table is reclaimed
        for (Table q : quiet)
            assertTrue(q.name + " should be flushed", q.totalFlushes() >= 1);

        // freeloaders go first: the last quiet table to be flushed flushes no later than the first busy flush
        long lastQuietFirstFlush = -1;
        for (Table q : quiet)
            lastQuietFirstFlush = Math.max(lastQuietFirstFlush, q.firstFlushNanos);
        for (Table b : busy)
        {
            if (b.firstFlushNanos >= 0)
                assertTrue("busy table flushed before a quiet table still held its space",
                           b.firstFlushNanos >= lastQuietFirstFlush);
        }
    }

    @Test
    public void maxDataAgeFlushesEvenABusyTable()
    {
        // one always-busy table; no idle trigger; no pressure.  Its oldest data must age out and flush.
        List<Table> tables = new ArrayList<>();
        long end = TimeUnit.SECONDS.toNanos(120);
        tables.add(new Table("busy", 0, end + TICK, 1));
        FlushPolicy p = new FlushPolicy(0, TimeUnit.SECONDS.toNanos(30), 0.0, PressureVictim.LEAST_RECENTLY_WRITTEN);
        Result r = run(tables, p, end, 1_000_000);
        report("max data age flushes a busy table", r, 1_000_000);
        assertEquals(0, r.idleFlushes);
        assertEquals(0, r.pressureFlushes);
        assertTrue("busy table must be flushed for staleness", tables.get(0).ageFlushes >= 1);
    }

    @Test
    public void pressureAloneEvictsStaleBeforeBusyUnderLRW()
    {
        // IDLE off, so the ordering is driven purely by the LRW victim choice, not the idle timer.
        List<Table> tables = new ArrayList<>();
        List<Table> busy = new ArrayList<>();
        List<Table> quiet = new ArrayList<>();
        long end = TimeUnit.SECONDS.toNanos(120);
        for (int i = 0; i < 3; i++)
        {
            Table t = new Table("busy" + i, 0, end + TICK, 1);
            tables.add(t);
            busy.add(t);
        }
        for (int i = 0; i < 5; i++)
        {
            Table t = new Table("quiet" + i, 0, TimeUnit.SECONDS.toNanos(10), 1);
            tables.add(t);
            quiet.add(t);
        }
        FlushPolicy p = new FlushPolicy(0, 0, 0.10, PressureVictim.LEAST_RECENTLY_WRITTEN);
        Result r = run(tables, p, end, 120);
        report("pure pressure, LRW: stale before busy", r, 120);

        assertEquals("IDLE must not fire when disabled", 0, r.idleFlushes);
        long lastQuietFirstFlush = -1;
        for (Table q : quiet)
        {
            assertTrue(q.name + " should be pressure-flushed", q.pressureFlushes >= 1);
            lastQuietFirstFlush = Math.max(lastQuietFirstFlush, q.firstFlushNanos);
        }
        for (Table b : busy)
        {
            if (b.firstFlushNanos >= 0)
                assertTrue("busy flushed before a stale table under pure LRW pressure",
                           b.firstFlushNanos > lastQuietFirstFlush);
        }
    }

    private static List<Table> whaleWorkload()
    {
        // 5 small tables that go quiet after 10s (stale, few units); 1 whale that keeps writing (recent, many
        // units).  Under pressure, LRW should evict a stale small first; MOST_SEGMENTS should evict the whale.
        List<Table> tables = new ArrayList<>();
        long end = TimeUnit.SECONDS.toNanos(120);
        for (int i = 0; i < 5; i++)
            tables.add(new Table("small" + i, 0, TimeUnit.SECONDS.toNanos(10), 1));
        tables.add(new Table("whale", 0, end + TICK, 5));
        return tables;
    }

    @Test
    public void victimPolicyChangesTheFirstPressureTarget()
    {
        long end = TimeUnit.SECONDS.toNanos(120);

        FlushPolicy lrw = new FlushPolicy(0, 0, 0.10, PressureVictim.LEAST_RECENTLY_WRITTEN);
        Result lrwResult = run(whaleWorkload(), lrw, end, 120);
        report("head-to-head: LRW victim", lrwResult, 120);

        FlushPolicy most = new FlushPolicy(0, 0, 0.10, PressureVictim.MOST_SEGMENTS);
        Result mostResult = run(whaleWorkload(), most, end, 120);
        report("head-to-head: MOST_SEGMENTS victim", mostResult, 120);

        // Same workload, different victim: LRW spares the whale and evicts a stale small first;
        // MOST_SEGMENTS evicts the whale first.
        assertTrue("LRW first victim should be a stale small table, was " + lrwResult.firstPressureVictim,
                   lrwResult.firstPressureVictim != null && lrwResult.firstPressureVictim.startsWith("small"));
        assertEquals("MOST_SEGMENTS first victim should be the whale",
                     "whale", mostResult.firstPressureVictim);
    }

    @Test
    public void idleWhaleIsReclaimedFirstUnderLRW()
    {
        // The inverse of the head-to-head: here the whale itself goes quiet.  A size-blind worry about LRW is
        // that it pins a big stale memtable while it evicts small busy ones.  It does not: once the whale stops
        // writing, its last-write time freezes, so LRW makes it the victim and reclaims all 100 units at once.
        // IDLE is OFF, so this is the LRW victim choice alone, not the idle timer.
        List<Table> tables = new ArrayList<>();
        List<Table> busy = new ArrayList<>();
        long end = TimeUnit.SECONDS.toNanos(120);
        for (int i = 0; i < 3; i++)
        {
            Table t = new Table("busy" + i, 0, end + TICK, 1);
            tables.add(t);
            busy.add(t);
        }
        Table whale = new Table("whale", 0, TimeUnit.SECONDS.toNanos(10), 10); // 100 units, then idle
        tables.add(whale);

        FlushPolicy p = new FlushPolicy(0, 0, 0.10, PressureVictim.LEAST_RECENTLY_WRITTEN);
        Result r = run(tables, p, end, 150);
        report("idle whale reclaimed first under LRW", r, 150);

        assertEquals("IDLE must not fire when disabled", 0, r.idleFlushes);
        assertFalse("pool must never exhaust", r.everExhausted);
        assertEquals("the stale whale must be the first pressure victim", "whale", r.firstPressureVictim);
        assertTrue("the whale must be reclaimed", whale.pressureFlushes >= 1);
        // The whale is caught promptly, not pinned: it flushes well before the max-age or a late-run tick.
        assertTrue("whale reclaimed too late (firstT=" + whale.firstFlushNanos / TICK + "s)",
                   whale.firstFlushNanos >= 0 && whale.firstFlushNanos <= TimeUnit.SECONDS.toNanos(15));
    }

    @Test
    public void idleFlushesWithFreeSpaceToSpare()
    {
        // Huge pool so pressure never fires; the IDLE trigger alone must reclaim tables that went quiet.
        List<Table> tables = new ArrayList<>();
        for (int i = 0; i < 4; i++)
            tables.add(new Table("t" + i, 0, TimeUnit.SECONDS.toNanos(10), 1));
        FlushPolicy p = new FlushPolicy(TimeUnit.SECONDS.toNanos(20), 0, 0.0, PressureVictim.LEAST_RECENTLY_WRITTEN);
        Result r = run(tables, p, TimeUnit.SECONDS.toNanos(60), 1_000_000);
        report("idle with free space to spare", r, 1_000_000);
        assertEquals("no pressure should fire with a huge pool", 0, r.pressureFlushes);
        assertEquals("every quiet table should flush on the idle timer", 4, r.idleFlushes);
    }
}
