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

package org.apache.cassandra.distributed.test.accord;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.Row;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.simulator.paxos.HistoryValidator;
import org.apache.cassandra.simulator.paxos.StrictSerializabilityValidator;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertTrue;

/**
 * Randomized transaction bug finder for Accord.
 *
 * The test fires many random Accord transactions at a real 3-node in-JVM cluster and checks every
 * observation against a strict-serializability oracle. Accord promises strict-serializable
 * transactions, so any observed history the oracle cannot linearize is a bug.
 *
 * The workload is the append-register from PairOfSequencesAccordSimulation. Each partition holds a
 * running count and a text sequence of the write ids applied to it. A write appends a unique id and
 * increments the count. A read returns the count and the ordered sequence.
 *
 * The test detects five bug classes, in the user's triage order:
 *   1. DATA_LOSS  - a committed append is missing from a later read. Two checks: the inline
 *                   seq.length == count invariant, and a final sweep that asserts every id this
 *                   driver saw commit reappears in a final read of its partition.
 *   2. LOCKUP     - a transaction never returns. Each op runs under a hard per-op timeout; a
 *                   timeout is a lockup, reported with the seed and the op, never left to hang.
 *   3. CRASH      - execute throws an unexpected exception (outside the known preempt/timeout set).
 *   4. NPE        - a NullPointerException anywhere in the failure chain.
 *   5. INCORRECT  - the strict-serializability oracle throws HistoryViolation.
 *
 * Design notes:
 * - The oracle (StrictSerializabilityValidator) is not thread-safe, so witness/read/write/close run
 *   under one lock. Only the check is serialized; the transactions run concurrently.
 * - A shared logical clock stamps a start tick before each transaction and an end tick after it. This
 *   captures the real-time order the oracle needs.
 * - The transaction append (seq = seq + ?) is not idempotent, so a preempted or timed-out transaction
 *   is never retried. Its writes are recorded as unknown-outcome, which the oracle handles.
 *
 * Cost tiers (per TESTING.md):
 * - The default @Test is the PR gate. It runs a few thousand operations and finishes quickly.
 * - Set -Daccord.fuzz.ops=200000 (or higher) for the weekend burn.
 * - Set -Daccord.fuzz.seed=... to replay a failing seed. The seed always prints at start and on failure.
 */
public class AccordRandomTransactionFuzzTest extends AccordTestBase
{
    private static final Logger logger = LoggerFactory.getLogger(AccordRandomTransactionFuzzTest.class);

    private static final int NODES = 3;
    private static final int KEY_COUNT = Integer.getInteger("accord.fuzz.keys", 12);
    private static final int WORKERS = Integer.getInteger("accord.fuzz.workers", 6);
    private static final int OPS = Integer.getInteger("accord.fuzz.ops", 3000);
    private static final int ROUNDS = Integer.getInteger("accord.fuzz.rounds", 1);
    private static final int MAX_KEYS_PER_TXN = Integer.getInteger("accord.fuzz.max_keys_per_txn", 3);
    private static final int PER_OP_TIMEOUT_SECONDS = Integer.getInteger("accord.fuzz.op_timeout_s", 30);
    private static final int RUN_TIMEOUT_MINUTES = Integer.getInteger("accord.fuzz.run_timeout_min", 30);

    // Fault injection. When on, a scheduler thread drops one random Accord verb between one random
    // node pair for FAULT_ON_MS, then heals for FAULT_OFF_MS, over and over during the round. Dropped
    // messages force the coordinator into recovery and invalidation, the paths a steady-state workload
    // never reaches. The oracle and the per-op timeout stay the detectors: a real bug shows up as a
    // stall (LOCKUP), a crash, or an unlinearizable history (INCORRECT), not as a benign preempt.
    private static final boolean FAULTS = Boolean.getBoolean("accord.fuzz.faults");
    private static final int FAULT_ON_MS = Integer.getInteger("accord.fuzz.fault_on_ms", 400);
    private static final int FAULT_OFF_MS = Integer.getInteger("accord.fuzz.fault_off_ms", 250);

    // The verbs the fault scheduler drops. These are the core Accord consensus, commit, apply, read,
    // and recovery messages; dropping any one drives recovery or invalidation.
    private static final int[] FAULT_VERBS = {
        Verb.ACCORD_PRE_ACCEPT_REQ.id,
        Verb.ACCORD_ACCEPT_REQ.id,
        Verb.ACCORD_COMMIT_REQ.id,
        Verb.ACCORD_APPLY_REQ.id,
        Verb.ACCORD_READ_REQ.id,
        Verb.ACCORD_BEGIN_RECOVER_REQ.id,
    };

    // Node-bounce injection. When on, a scheduler thread repeatedly shuts one node down, waits, then
    // starts it back up, over and over during the round. A restart forces Accord to replay its journal and
    // re-initialise topology, paths the message-drop faults never reach. At most one node is down at a
    // time, so a 3-node cluster keeps a quorum. A node that cannot restart (startup throws) is a real
    // Accord failure and is recorded directly. Bounce and message-drop faults do not run together; running
    // both could drop a second node below quorum and produce a false stall.
    private static final boolean BOUNCE = Boolean.getBoolean("accord.fuzz.bounce");
    private static final int BOUNCE_DOWN_MS = Integer.getInteger("accord.fuzz.bounce_down_ms", 3000);
    private static final int BOUNCE_UP_MS = Integer.getInteger("accord.fuzz.bounce_up_ms", 5000);

    private static final String KS = "accord_fuzz";

    // One long-lived table for the whole run. Each round owns a disjoint partition-key range
    // (round r uses pks [r*KEY_COUNT, (r+1)*KEY_COUNT)), so no round can contaminate the next.
    // A late recovered write from a prior round lands on a pk the next round never touches, so the
    // fresh-per-round oracle never sees it. Dropping an Accord table drives an expensive durability
    // barrier by design, so the round reset must never depend on DROP or TRUNCATE.
    private static final String TABLE = KS + ".tbl";
    private static String selectTemplate(String table) { return "SELECT pk, count, seq FROM " + table + " WHERE pk IN (%s);"; }
    private static String updateStmt(String table) { return "UPDATE " + table + " SET count += 1, seq = seq + ? WHERE pk = ?;"; }

    /** Bug classes, declared highest triage priority first. */
    private enum BugClass { DATA_LOSS, LOCKUP, CRASH, NPE, INCORRECT }

    private static final class Failure
    {
        final BugClass kind;
        final String message;
        final Throwable cause;
        Failure(BugClass kind, String message, Throwable cause) { this.kind = kind; this.message = message; this.cause = cause; }
    }

    @Override
    protected Logger logger()
    {
        return logger;
    }

    @BeforeClass
    public static void setupClass() throws IOException
    {
        // A short, fixed recover delay makes a coordinator start recovery within the per-op budget when
        // the fault scheduler drops its messages. It is harmless for the steady-state run: recovery never
        // fires when no message is dropped.
        setupCluster(builder -> builder.appendConfig(config -> {
            config.with(GOSSIP, NETWORK, NATIVE_PROTOCOL).set("accord.recover_txn", "1s");
        }), NODES);
    }

    @Test
    public void fuzz() throws Throwable
    {
        long baseSeed = Long.getLong("accord.fuzz.seed", System.nanoTime());
        logger.info("Accord random transaction fuzz: baseSeed={} rounds={} ops/round={} workers={} keys={} opTimeout={}s faults={} mode=full",
                    baseSeed, ROUNDS, OPS, WORKERS, KEY_COUNT, PER_OP_TIMEOUT_SECONDS, FAULTS);

        // Keyspace and one long-lived table, created once. The round reset never drops or truncates: a
        // DROP of an Accord table drives an expensive durability barrier by design. Instead each round
        // owns a disjoint partition-key range, so no round contaminates the next. Memory stays bounded
        // because the oracle is fresh per round and only tracks that round's KEY_COUNT keys; on disk the
        // seq column for a round's keys stops growing once the next round moves to a new range.
        SHARED_CLUSTER.schemaChange("CREATE KEYSPACE IF NOT EXISTS " + KS +
                                    " WITH replication = {'class':'SimpleStrategy', 'replication_factor':" + NODES + "}");
        SHARED_CLUSTER.schemaChange("CREATE TABLE " + TABLE +
                                    " (pk int, count int, seq text, PRIMARY KEY (pk)) WITH transactional_mode='full'");

        // Seed one starting row per pk across every round's range, once, before any round runs.
        int totalKeys = ROUNDS * KEY_COUNT;
        for (int pk = 0; pk < totalKeys; pk++)
            SHARED_CLUSTER.coordinator(1).execute("INSERT INTO " + TABLE +
                                                  " (pk, count, seq) VALUES (?, 0, '')",
                                                  ConsistencyLevel.ALL, pk);

        long totalCommitted = 0;
        long totalReads = 0;
        for (int round = 0; round < ROUNDS; round++)
        {
            long seed = baseSeed + round * 0x9E3779B97F4A7C15L;   // golden-ratio step; a distinct history per round
            int keyBase = round * KEY_COUNT;
            int[] pks = new int[KEY_COUNT];
            for (int i = 0; i < KEY_COUNT; i++)
                pks[i] = keyBase + i;

            RoundResult rr = runRound(seed, pks, round, TABLE);
            totalCommitted += rr.committed;
            totalReads += rr.reads;
            if (!rr.failures.isEmpty())
                throwTopFailure(rr.failures, seed, round);   // throws AssertionError, highest-priority class first
            logger.info("Accord fuzz round {} ok: seed={} committed={} reads={}", round, seed, rr.committed, rr.reads);
        }

        // Engagement guards: a green run is worthless if nothing ran or Accord never served.
        int accordWrites = getAccordWriteCount(1);
        assertTrue("No transactions committed; workload never engaged (baseSeed=" + baseSeed + ')', totalCommitted > 0);
        assertTrue("No reads observed; oracle saw nothing (baseSeed=" + baseSeed + ')', totalReads > 0);
        assertTrue("Accord served no writes; transactions did not use the Accord path (baseSeed=" + baseSeed + ')', accordWrites > 0);
    }

    private static final class RoundResult
    {
        final int committed;
        final int reads;
        final List<Failure> failures;
        RoundResult(int committed, int reads, List<Failure> failures) { this.committed = committed; this.reads = reads; this.failures = failures; }
    }

    private void throwTopFailure(List<Failure> failures, long seed, int round) throws Throwable
    {
        failures.sort((a, b) -> a.kind.ordinal() - b.kind.ordinal());  // highest priority first
        Failure top = failures.get(0);
        String replay = " Replay: -Daccord.fuzz.seed=" + seed + " -Daccord.fuzz.ops=" + OPS +
                        " -Daccord.fuzz.workers=" + WORKERS + " -Daccord.fuzz.keys=" + KEY_COUNT +
                        " -Daccord.fuzz.max_keys_per_txn=" + MAX_KEYS_PER_TXN + " -Daccord.fuzz.faults=" + FAULTS +
                        " -Daccord.fuzz.bounce=" + BOUNCE + " -Daccord.fuzz.rounds=1";
        throw new AssertionError("[round " + round + "][" + top.kind.name() + "] " + top.message + replay, top.cause);
    }

    private RoundResult runRound(long seed, int[] pks, int round, String table) throws Throwable
    {
        String selectTemplate = selectTemplate(table);
        String updateStmt = updateStmt(table);
        HistoryValidator validator = new StrictSerializabilityValidator(pks);
        Object validatorLock = new Object();

        AtomicInteger clock = new AtomicInteger(0);
        AtomicInteger opId = new AtomicInteger(0);
        AtomicInteger dispatched = new AtomicInteger(0);
        AtomicInteger committed = new AtomicInteger(0);
        AtomicInteger reads = new AtomicInteger(0);

        // Per-pk set of write ids this driver saw definitely commit. Used for the data-loss sweep.
        ConcurrentHashMap<Integer, java.util.Set<Integer>> committedIds = new ConcurrentHashMap<>();
        for (int pk : pks)
            committedIds.put(pk, ConcurrentHashMap.newKeySet());

        List<Failure> failures = new ArrayList<>();

        // A separate pool runs the raw CQL calls, so a worker can bound each one with Future.get.
        ExecutorService callPool = Executors.newCachedThreadPool();
        ExecutorService workerPool = Executors.newFixedThreadPool(WORKERS);
        List<Future<?>> tasks = new ArrayList<>(WORKERS);

        // Start the fault scheduler for this round, if faults are on. Message-drop faults do not run in
        // bounce mode, so a bounce never combines with a drop to lose quorum.
        AtomicBoolean faultStop = new AtomicBoolean(false);
        Thread faultThread = (FAULTS && !BOUNCE) ? startFaultScheduler(seed, faultStop) : null;

        // Start the bounce scheduler for this round, if bounce mode is on.
        AtomicBoolean bounceStop = new AtomicBoolean(false);
        Thread bounceThread = BOUNCE ? startBounceScheduler(seed, bounceStop, failures) : null;

        for (int w = 0; w < WORKERS; w++)
        {
            Random rng = new Random(seed * 31 + w);   // deterministic per worker for a given seed
            tasks.add(workerPool.submit(() -> {
                while (true)
                {
                    synchronized (failures) { if (!failures.isEmpty()) return; }

                    int op = dispatched.getAndIncrement();
                    if (op >= OPS)
                        return;

                    int id = opId.incrementAndGet();
                    int[] keys = pickKeys(rng, pks);
                    boolean[] doRead = new boolean[keys.length];
                    boolean[] doWrite = new boolean[keys.length];
                    for (int i = 0; i < keys.length; i++)
                    {
                        boolean r = rng.nextInt(100) < 60;
                        boolean wr = rng.nextInt(100) < 60;
                        if (!r && !wr) { r = true; wr = true; }
                        doRead[i] = r;
                        doWrite[i] = wr;
                    }

                    List<Object> binds = new ArrayList<>();
                    String cql = buildTxn(id, keys, doRead, doWrite, binds, selectTemplate, updateStmt);
                    int node = pickCoordinator(rng);

                    int start = clock.incrementAndGet();
                    Future<SimpleQueryResult> call = callPool.submit(
                        () -> SHARED_CLUSTER.coordinator(node).executeWithResult(cql, ConsistencyLevel.QUORUM, binds.toArray()));

                    SimpleQueryResult result = null;
                    Throwable error = null;
                    boolean lockup = false;
                    try
                    {
                        result = call.get(PER_OP_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    }
                    catch (TimeoutException te)
                    {
                        lockup = true;
                        call.cancel(true);
                    }
                    catch (Throwable t)
                    {
                        error = t.getCause() != null ? t.getCause() : t;
                    }
                    int end = clock.incrementAndGet();

                    // 2. LOCKUP - never returned inside the per-op budget.
                    if (lockup)
                    {
                        record(failures, new Failure(BugClass.LOCKUP,
                            String.format("Transaction did not return within %ds. op=%d id=%d node=%d cql=%n%s",
                                          PER_OP_TIMEOUT_SECONDS, op, id, node, cql), null));
                        dispatched.set(OPS);
                        return;
                    }

                    // 3/4. CRASH or NPE - an unexpected exception. Known preempt/timeout is a benign unknown outcome.
                    if (error != null)
                    {
                        String trace = stackToString(error);
                        if (trace.contains("NullPointerException"))
                        {
                            record(failures, new Failure(BugClass.NPE,
                                String.format("NullPointerException from a transaction. op=%d id=%d node=%d cql=%n%s", op, id, node, cql), error));
                            dispatched.set(OPS);
                            return;
                        }
                        if (!isBenign(trace))
                        {
                            record(failures, new Failure(BugClass.CRASH,
                                String.format("Unexpected exception from a transaction. op=%d id=%d node=%d cql=%n%s", op, id, node, cql), error));
                            dispatched.set(OPS);
                            return;
                        }
                        // benign: outcome unknown. Record NOTHING to the oracle, exactly as the reference
                        // PairOfSequencesAccordSimulation does (it only witnesses when result != null). This
                        // multi-key oracle treats every witnessed write as definite; recording an unknown
                        // write would make the oracle expect a value that never committed and wrongly report
                        // "Writes not witnessed". The verifier's blind-write logic still tolerates a later
                        // read that contains an unknown write's id, so skipping the failed op is safe.
                        continue;
                    }

                    // Only a definite success reaches the oracle.
                    synchronized (validatorLock)
                    {
                        try (HistoryValidator.Checker checker = validator.witness(op, start, end))
                        {
                            while (result.hasNext())
                            {
                                Row row = result.next();
                                int pk = row.getInteger("pk");
                                int count = row.getInteger("count", 0);
                                int[] seq = parseSeq(row.getString("seq", ""));
                                // 1. DATA_LOSS inline: a committed append vanished from this partition.
                                if (seq.length != count)
                                {
                                    record(failures, new Failure(BugClass.DATA_LOSS,
                                        String.format("seq/count mismatch pk=%d count=%d seq=%s op=%d", pk, count, Arrays.toString(seq), op), null));
                                    dispatched.set(OPS);
                                    return;
                                }
                                checker.read(pk, id, count, seq);
                                reads.incrementAndGet();
                            }
                            committed.incrementAndGet();
                            // Record every write this op definitely committed, both for the oracle and the
                            // data-loss sweep.
                            for (int i = 0; i < keys.length; i++)
                                if (doWrite[i])
                                {
                                    committedIds.get(keys[i]).add(id);
                                    checker.write(keys[i], id, true);
                                }
                        }
                        catch (accord.verify.HistoryViolation | org.apache.cassandra.simulator.paxos.HistoryViolation e)
                        {
                            // 5. INCORRECT - the observed history is not strict-serializable. The oracle
                            // throws the accord type from witnessRead/witnessWrite, and the paxos-wrapped
                            // type from apply() on close(); both are the same class of finding.
                            record(failures, new Failure(BugClass.INCORRECT,
                                String.format("Strict-serializability violation. op=%d id=%d: %s", op, id, e.getMessage()), e));
                            dispatched.set(OPS);
                            return;
                        }
                        catch (Throwable t)
                        {
                            record(failures, new Failure(BugClass.CRASH,
                                String.format("Oracle threw while checking op=%d id=%d", op, id), t));
                            dispatched.set(OPS);
                            return;
                        }
                    }
                }
            }));
        }

        workerPool.shutdown();
        boolean finished = workerPool.awaitTermination(RUN_TIMEOUT_MINUTES, TimeUnit.MINUTES);
        for (Future<?> f : tasks)
        {
            try { f.get(1, TimeUnit.MINUTES); }
            catch (Throwable t) { record(failures, new Failure(BugClass.CRASH, "Worker thread failed", t.getCause() != null ? t.getCause() : t)); }
        }
        workerPool.shutdownNow();
        callPool.shutdownNow();

        // Stop faults and heal every filter before the sweep, so the final reads see a healthy cluster.
        // A committed write that a healthy cluster cannot return is real data loss, not a dropped message.
        if (faultThread != null)
        {
            faultStop.set(true);
            faultThread.interrupt();
            faultThread.join(TimeUnit.SECONDS.toMillis(30));
        }
        SHARED_CLUSTER.filters().reset();

        // Stop bouncing and make sure every node is back up before the sweep. The scheduler polls the stop
        // flag, so it exits after its current phase; join generously, because a startup can be slow. If a
        // node is still down (the scheduler stopped while it was down), bring it up. A startup that throws
        // here means the node could not restart; the scheduler already recorded that as a real failure.
        if (bounceThread != null)
        {
            bounceStop.set(true);
            bounceThread.join(TimeUnit.SECONDS.toMillis(120));
            for (int n = 1; n <= NODES; n++)
            {
                IInvokableInstance inst = SHARED_CLUSTER.get(n);
                if (inst.isShutdown())
                    try { inst.startup(); }
                    catch (Throwable up)
                    {
                        record(failures, new Failure(BugClass.CRASH,
                            String.format("Node %d failed to restart during round cleanup", n),
                            up.getCause() != null ? up.getCause() : up));
                    }
            }
            // Every node is back up. Before the round returns and the caller drops the Accord table, wait
            // for the ring to be healthy and for schema to agree across the cluster. A restarted node needs
            // to rejoin gossip and catch up before it can answer the DropAccordTable safe-to-drop barrier;
            // dropping the table too early makes that barrier block forever. A restart that never rejoins is
            // a real failure, so surface it as a LOCKUP instead of hanging the whole run.
            if (failures.isEmpty())
                try
                {
                    for (int n = 1; n <= NODES; n++)
                        ClusterUtils.awaitRingHealthy(SHARED_CLUSTER.get(n));
                    ClusterUtils.awaitGossipSchemaMatch(SHARED_CLUSTER);
                }
                catch (Throwable settle)
                {
                    record(failures, new Failure(BugClass.LOCKUP,
                        "Cluster did not return to a healthy, schema-agreed ring after node bounces", settle));
                }
        }

        if (!finished)
            record(failures, new Failure(BugClass.LOCKUP,
                String.format("Round did not finish within %d minutes; workers are stuck.", RUN_TIMEOUT_MINUTES), null));

        // 1. DATA_LOSS sweep: every id we saw commit must still be present in a final read of its pk.
        // Let the cluster settle after healing, so in-flight recovery finishes before the sweep reads.
        if (failures.isEmpty())
        {
            if (FAULTS || BOUNCE)
                try { Thread.sleep(TimeUnit.SECONDS.toMillis(5)); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            dataLossSweep(committedIds, pks, failures, seed, selectTemplate);
        }

        int accordWrites = getAccordWriteCount(1);
        int accordReads = getAccordReadCount(1);
        logger.info("Accord fuzz round {} done: seed={} dispatched={} committed={} readsObserved={} accordWrites={} accordReads={} failures={}",
                    round, seed, Math.min(dispatched.get(), OPS), committed.get(), reads.get(), accordWrites, accordReads, failures.size());

        return new RoundResult(committed.get(), reads.get(), failures);
    }

    private void dataLossSweep(ConcurrentHashMap<Integer, java.util.Set<Integer>> committedIds, int[] pks, List<Failure> failures, long seed, String selectTemplate)
    {
        for (int pk : pks)
        {
            java.util.Set<Integer> expected = committedIds.get(pk);
            if (expected.isEmpty())
                continue;
            SimpleQueryResult r = SHARED_CLUSTER.coordinator(1)
                                                .executeWithResult(String.format(selectTemplate, "?"), ConsistencyLevel.QUORUM, pk);
            java.util.Set<Integer> present = new java.util.HashSet<>();
            while (r.hasNext())
                for (int v : parseSeq(r.next().getString("seq", "")))
                    present.add(v);
            java.util.Set<Integer> missing = new TreeSet<>(expected);
            missing.removeAll(present);
            if (!missing.isEmpty())
            {
                record(failures, new Failure(BugClass.DATA_LOSS,
                    String.format("pk=%d lost committed write ids %s (seed=%d)", pk, missing, seed), null));
                return;
            }
        }
    }

    /**
     * Start a daemon thread that repeatedly drops one random Accord verb between one random directed node
     * pair, then heals it. The cycle is: install a drop filter, wait FAULT_ON_MS, remove that one filter,
     * wait FAULT_OFF_MS. It removes only the filter it installed, so it never clobbers another filter.
     * The choices are seeded, so a failing seed replays the same fault sequence order (thread timing still
     * varies, but the verb and pair sequence is deterministic).
     */
    private Thread startFaultScheduler(long seed, AtomicBoolean stop)
    {
        Random frng = new Random(seed ^ 0x5DEECE66DL);
        Thread t = new Thread(() -> {
            while (!stop.get())
            {
                int verb = FAULT_VERBS[frng.nextInt(FAULT_VERBS.length)];
                int from = 1 + frng.nextInt(NODES);
                int to = 1 + frng.nextInt(NODES);
                if (to == from)
                    to = 1 + (to % NODES);   // a distinct target; a self-drop would filter nothing useful
                IMessageFilters.Filter f =
                    SHARED_CLUSTER.filters().outbound().from(from).to(to).verbs(verb).drop();
                try
                {
                    Thread.sleep(FAULT_ON_MS);
                }
                catch (InterruptedException e)
                {
                    f.off();
                    return;
                }
                f.off();
                try
                {
                    Thread.sleep(FAULT_OFF_MS);
                }
                catch (InterruptedException e)
                {
                    return;
                }
            }
        }, "accord-fuzz-faults");
        t.setDaemon(true);
        t.start();
        return t;
    }

    /**
     * Start a daemon thread that repeatedly bounces one random node: shut it down, wait BOUNCE_DOWN_MS,
     * start it back up, wait BOUNCE_UP_MS, and repeat. Only one node is ever down at a time, so a 3-node
     * cluster keeps a quorum and the workers make progress on the other two.
     *
     * A startup that throws is a real Accord restart failure (journal replay or topology init). The
     * scheduler records it as a CRASH finding, which stops the round. Node choice is seeded, so a failing
     * seed replays the same node sequence.
     */
    private Thread startBounceScheduler(long seed, AtomicBoolean stop, List<Failure> failures)
    {
        Random brng = new Random(seed ^ 0x9E3779B97F4A7C15L);
        Thread t = new Thread(() -> {
            while (!stop.get())
            {
                int n = 1 + brng.nextInt(NODES);
                IInvokableInstance inst = SHARED_CLUSTER.get(n);
                try
                {
                    inst.shutdown(false).get(60, TimeUnit.SECONDS);
                }
                catch (Throwable downEx)
                {
                    record(failures, new Failure(BugClass.CRASH,
                        String.format("Node %d shutdown did not complete within 60s during bounce", n),
                        downEx.getCause() != null ? downEx.getCause() : downEx));
                    return;
                }
                if (!sleepPolling(BOUNCE_DOWN_MS, stop))
                {
                    // Stop requested while the node is down. Bring it back so cleanup finds a healthy ring.
                    try { inst.startup(); } catch (Throwable ignore) { /* cleanup will record if still down */ }
                    return;
                }
                try
                {
                    inst.startup();
                }
                catch (Throwable upEx)
                {
                    // A node that cannot restart is a real Accord failure: journal replay or topology init.
                    record(failures, new Failure(BugClass.CRASH,
                        String.format("Node %d FAILED TO RESTART during bounce (journal replay/topology init)", n),
                        upEx.getCause() != null ? upEx.getCause() : upEx));
                    return;
                }
                if (!sleepPolling(BOUNCE_UP_MS, stop))
                    return;
            }
        }, "accord-fuzz-bounce");
        t.setDaemon(true);
        t.start();
        return t;
    }

    /** Sleep up to totalMs, checking the stop flag every 200ms. Returns false if a stop was requested. */
    private static boolean sleepPolling(int totalMs, AtomicBoolean stop)
    {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(totalMs);
        while (System.nanoTime() < deadline)
        {
            if (stop.get())
                return false;
            try { Thread.sleep(200); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); return false; }
        }
        return !stop.get();
    }

    private static void record(List<Failure> failures, Failure f)
    {
        synchronized (failures) { failures.add(f); }
    }

    private static boolean isBenign(String trace)
    {
        // Always benign: preempt, invalidation, and timeout are normal unknown-outcome results. Accord can
        // preempt or time out a transaction under contention with no fault injection at all.
        boolean always = trace.contains("Preempt")
                         || trace.contains("Invalidated")
                         || trace.contains("Timeout")
                         || trace.contains("timed out")
                         || trace.contains("TimedOut");
        if (always)
            return true;
        // Benign only under fault injection: exhaustion and unavailability mean the coordinator ran out of
        // reachable replicas because we dropped its messages. That is the database correctly reporting it
        // could not guarantee completion under the induced partition; the outcome is unknown, like a
        // timeout. Without faults, exhaustion is unexpected and must stay flagged.
        if ((FAULTS || BOUNCE) && (trace.contains("Exhausted") || trace.contains("Unavailable")))
            return true;
        // Benign only under node bounce: a worker op can hit a node that is down. The coordinator or the
        // client sees a connection drop, a "shutting down" message, or "cannot achieve consistency". These
        // are the expected result of a restart, not a bug. The real restart-failure signal comes from the
        // bounce scheduler's startup() catch, which records a CRASH when a node fails to replay its journal.
        if (BOUNCE && (trace.contains("shutting down")
                       || trace.contains("shut down")
                       || trace.contains("ConnectException")
                       || trace.contains("Connection refused")
                       || trace.contains("Cannot achieve consistency")
                       || trace.contains("NoHostAvailable")
                       || trace.contains("All host(s)")
                       || trace.contains("no live replicas")
                       || trace.contains("Can't use shutdown")
                       || trace.contains("delegate is null")
                       || trace.contains("Cannot read from a bootstrapping")))
            return true;
        return false;
    }

    private static String stackToString(Throwable t)
    {
        StringWriter sw = new StringWriter();
        t.printStackTrace(new PrintWriter(sw));
        return sw.toString();
    }

    /**
     * Pick a coordinator node for one op. Without bounce, any node is fine. Under bounce, prefer a node
     * that is currently up, so most ops still reach Accord while one replica restarts. This is best-effort:
     * the chosen node can still go down before the call, so isBenign also treats the framework's
     * shutdown-node error as an unknown outcome.
     */
    private int pickCoordinator(Random rng)
    {
        int node = 1 + rng.nextInt(NODES);
        if (!BOUNCE)
            return node;
        for (int attempt = 0; attempt < NODES; attempt++)
        {
            int candidate = 1 + ((node - 1 + attempt) % NODES);
            if (!SHARED_CLUSTER.get(candidate).isShutdown())
                return candidate;
        }
        return node;
    }

    private static int[] pickKeys(Random rng, int[] pks)
    {
        // Never ask for more distinct keys than exist. The keys must be distinct, so a request larger
        // than the key count can never be satisfied and the rejection loop below would spin forever.
        int n = 1 + rng.nextInt(Math.min(MAX_KEYS_PER_TXN, pks.length));
        // Distinct keys, sorted, so the IN clause and write set never repeat a pk within one txn.
        // Draw from this round's pk range so a round never touches another round's keys.
        TreeSet<Integer> set = new TreeSet<>();
        while (set.size() < n)
            set.add(pks[rng.nextInt(pks.length)]);
        int[] keys = new int[set.size()];
        int i = 0;
        for (int k : set)
            keys[i++] = k;
        return keys;
    }

    private static String buildTxn(int id, int[] keys, boolean[] doRead, boolean[] doWrite, List<Object> binds,
                                   String selectTemplate, String updateStmt)
    {
        List<Integer> readKeys = new ArrayList<>();
        for (int i = 0; i < keys.length; i++)
            if (doRead[i])
                readKeys.add(keys[i]);

        StringBuilder sb = new StringBuilder();
        sb.append("BEGIN TRANSACTION\n");
        if (!readKeys.isEmpty())
        {
            StringBuilder in = new StringBuilder();
            for (int j = 0; j < readKeys.size(); j++)
            {
                if (j > 0) in.append(", ");
                in.append('?');
                binds.add(readKeys.get(j));
            }
            sb.append('\t').append(String.format(selectTemplate, in)).append('\n');
        }
        for (int i = 0; i < keys.length; i++)
        {
            if (doWrite[i])
            {
                sb.append('\t').append(updateStmt).append('\n');
                binds.add(id + ",");
                binds.add(keys[i]);
            }
        }
        sb.append("COMMIT TRANSACTION");
        return sb.toString();
    }

    private static int[] parseSeq(String seq)
    {
        return Arrays.stream(seq.split(","))
                     .filter(s -> !s.isEmpty())
                     .mapToInt(Integer::parseInt)
                     .toArray();
    }
}
