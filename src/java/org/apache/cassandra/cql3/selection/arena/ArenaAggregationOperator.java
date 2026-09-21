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
package org.apache.cassandra.cql3.selection.arena;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CqlTransformDeadline;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.cql3.selection.Selection;
import org.apache.cassandra.cql3.selection.Selector;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.MonotonicClock;

/**
 * Arena-based single-partition sort/dedup operator.
 * Leases scratch space from ArenaScratchPool, performs real projection via Selectors.
 */
public final class ArenaAggregationOperator implements AutoCloseable
{
    private static final Logger logger = LoggerFactory.getLogger(ArenaAggregationOperator.class);

    // Ranges at or below this width sort faster with insertion sort than with recursive partitioning.
    private static final int INSERTION_SORT_THRESHOLD = 16;

    private final ArenaScratchPool.QueryScratch queryScratch;
    private final ArenaOperatorPlan plan;
    private final ArenaRowBuffer buffer;
    private final ArenaRowComparator comparator;
    private final int maxRows;
    private final int columnCount;

    // The wall-clock deadline for the in-memory transform (sort + materialize).  Armed by beginTransform;
    // when the cap is disabled, its check() never throws.  Null before the first beginTransform call.
    private CqlTransformDeadline transformDeadline;

    private ArenaAggregationOperator(ArenaOperatorPlan plan, int columnCount, long deadlineNanos) throws ArenaCapacityException
    {
        this.plan = plan;
        this.columnCount = columnCount;
        // A cap above Integer.MAX_VALUE can never be reached by an in-memory materialization, and it is
        // used to size on-heap arrays.  Saturate to Integer.MAX_VALUE rather than narrow-cast, which
        // would wrap to a negative value and break the row guard (negative array size / first-row reject).
        long configuredMaxRows = DatabaseDescriptor.getCqlArenaAggregationMaxRows();
        this.maxRows = configuredMaxRows > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) configuredMaxRows;

        long maxQueryBytes = DatabaseDescriptor.getCqlArenaAggregationMaxQueryBytes();

        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        this.queryScratch = pool.acquire(maxQueryBytes, deadlineNanos);
        this.buffer = new ArenaRowBuffer(queryScratch.space(), queryScratch.spillHandler(), columnCount, maxRows,
                                         queryScratch.perQueryCapBytes());
        this.comparator = new ArenaRowComparator(buffer,
                                                  plan.getKeyColumnIndices(),
                                                  plan.getKeyColumnTypes(),
                                                  plan.getKeyColumnReversed());
        // The comparator encodes each row's packed prefix into the buffer's off-heap sort index on
        // append, so bind it before any row is buffered.
        this.buffer.bindIndex(comparator);
    }

    /**
     * Execute arena aggregation over a single partition.
     */
    public static ResultSet execute(RowIterator partition,
                                    QueryOptions options,
                                    Selection selection,
                                    ArenaOperatorPlan plan,
                                    int userLimit,
                                    ResultSet.ResultMetadata resultMetadata,
                                    TableMetadata table,
                                    long nowInSec,
                                    long deadlineNanos,
                                    boolean appendWindowRank) throws InvalidRequestException
    {
        int columnCount = selection.getResultMetadata().names.size();

        try (ArenaAggregationOperator operator = new ArenaAggregationOperator(plan, columnCount, deadlineNanos))
        {
            operator.bufferPartition(partition, selection, options, table, nowInSec);
            // Arm the transform timeout now: the partition is read, so the cap measures only the
            // CPU-bound sort and materialize that follow, not the read.
            operator.beginTransform();
            // A window (ROW_NUMBER) query ranks every row by its position in the FULL sorted buffer,
            // so it must sort the whole buffer; pass limit 0 to force the full sort.  A plain ORDER BY
            // ... LIMIT k passes the user limit so a small k routes through the bounded top-K path.
            operator.sortRows(appendWindowRank ? 0 : userLimit);
            ResultSet result = operator.materialize(resultMetadata, userLimit, appendWindowRank);
            if (logger.isDebugEnabled())
                logger.debug("Arena aggregation path taken: {} rows buffered, {} bytes leased, key columns {}",
                             operator.buffer.getRowCount(), operator.queryScratch.space().capacity(), plan.getKeyColumnIndices());
            return result;
        }
        catch (ArenaCapacityException e)
        {
            // A capacity breach is a user-facing limit, not a defect: surface it as an invalid request
            // naming the knob to raise.
            logger.warn("Arena capacity exceeded: {}", e.getMessage());
            throw new InvalidRequestException(e.getMessage());
        }
        catch (OverloadedException e)
        {
            // Transient backpressure, not a defect: let it propagate so the driver backs off.
            throw e;
        }
        catch (InvalidRequestException e)
        {
            // A user-facing limit (transform timeout, row cap) surfaced by the transform itself; the
            // try-with-resources close has already returned the scratch lease.  Propagate it as-is rather
            // than log it as an internal error.
            throw e;
        }
        catch (RuntimeException e)
        {
            // An internal defect (NPE, buffer fault) is not the user's fault: log it and let it surface
            // as an internal error rather than masking it as an invalid request.
            logger.error("Arena aggregation internal error", e);
            throw e;
        }
    }

    /**
     * Test-support entry: buffer already-projected synthetic rows, sort them by the plan's key, and
     * return the top rows in sorted order.  This drives the SAME code the query path drives -- the
     * real {@link ArenaRowBuffer#appendRow} for buffering, {@link #sortRows(int)} (which selects the
     * bounded top-K path when {@code limit} is small relative to the buffered row count, otherwise the
     * introsort, both over {@link ArenaRowComparator#compare}, which reads key columns straight off the
     * backing segment into reusable scratch), and
     * {@link ArenaRowBuffer#extractRow} for materialization -- with no shortcut and no change to the
     * query path.  It only skips CQL parse/execute, row iteration, and projection, so a microbench can
     * isolate buffer+compare+sort cost.
     *
     * <p>Each call leases fresh scratch and releases it on return, matching one query's lifecycle.
     *
     * @param projectedRows   the projected rows; each row is a list of {@code columnCount} column
     *                        values (a null element means a null column), already in encoded bytes
     * @param columnCount     the number of columns per row
     * @param plan            an arena-owned, sort-needed plan (see {@link ArenaOperatorPlan#forSort})
     * @param limit           the number of top rows to return, or {@code <= 0} for all rows
     * @return the top {@code limit} rows in sorted order
     */
    @VisibleForTesting
    public static List<List<byte[]>> sortSyntheticRows(List<List<byte[]>> projectedRows,
                                                       int columnCount,
                                                       ArenaOperatorPlan plan,
                                                       int limit)
    {
        long deadlineNanos = MonotonicClock.Global.preciseTime.now() + TimeUnit.MINUTES.toNanos(10);
        try (ArenaAggregationOperator operator = new ArenaAggregationOperator(plan, columnCount, deadlineNanos))
        {
            // Buffer through the real appendRow path, computing null flags and the group hash exactly
            // as bufferPartition does.
            for (List<byte[]> row : projectedRows)
            {
                boolean[] nullFlags = new boolean[columnCount];
                for (int i = 0; i < columnCount; i++)
                    nullFlags[i] = (row.get(i) == null);
                int groupHash = Arrays.hashCode(row.toArray());
                operator.buffer.appendRow(row, nullFlags, groupHash);
            }

            // Drive the same path the query path drives, including arming the transform deadline.  A bench
            // run leaves the timeout disabled by default, so this is a no-op unless a test sets the knob.
            operator.beginTransform();
            operator.sortRows(limit);

            // Materialize the top rows in sorted order, mirroring the non-window branch of materialize.
            int count = operator.buffer.getRowCount();
            int effectiveLimit = (limit > 0 && limit < count) ? limit : count;
            List<List<byte[]>> out = new ArrayList<>(effectiveLimit);
            for (int i = 0; i < effectiveLimit; i++)
                out.add(operator.buffer.extractRow(i));
            return out;
        }
        catch (ArenaCapacityException e)
        {
            // A synthetic run that overruns the per-query lease or the row cap is a bench misconfiguration,
            // not a user request; surface it directly.  A transform-timeout overrun surfaces as an
            // (unchecked) InvalidRequestException and propagates on its own.
            throw new RuntimeException(e);
        }
    }

    private void bufferPartition(RowIterator partition,
                                 Selection selection,
                                 QueryOptions options,
                                 TableMetadata table,
                                 long nowInSec) throws ArenaCapacityException
    {
        Selection.Selectors selectors = selection.newSelectors(options);
        selectors.prepare(options);

        ProtocolVersion protocolVersion = options.getProtocolVersion();
        byte[][] keyComponents = getPartitionKeyComponentsAsBytes(table, partition.partitionKey());

        Selector.InputRow inputRow = null;

        while (partition.hasNext())
        {
            Row row = partition.next();

            // Create or reuse InputRow
            if (inputRow == null)
            {
                inputRow = new Selector.InputRow(protocolVersion,
                                                 selection.getColumns(),
                                                 false, // unmask
                                                 selectors.collectWritetimes(),
                                                 selectors.collectTTLs());
            }

            // Populate InputRow with column values (mirrors processPartition logic)
            for (ColumnMetadata def : selection.getColumns())
            {
                switch (def.kind)
                {
                    case PARTITION_KEY:
                        inputRow.add(keyComponents[def.position()]);
                        break;
                    case CLUSTERING:
                        inputRow.add(row.clustering().arrayAt(def.position()));
                        break;
                    case REGULAR:
                        inputRow.add(row.getColumnData(def), nowInSec);
                        break;
                    case STATIC:
                        inputRow.add(partition.staticRow().getColumnData(def), nowInSec);
                        break;
                }
            }

            // Project through selectors
            selectors.addInputRow(inputRow);
            List<byte[]> projectedRow = selectors.getOutputRow();

            // Build null flags
            boolean[] nullFlags = new boolean[columnCount];
            for (int i = 0; i < columnCount; i++)
            {
                nullFlags[i] = (projectedRow.get(i) == null);
            }

            // Calculate group hash
            int groupHash = Arrays.hashCode(projectedRow.toArray());

            // Append to buffer
            buffer.appendRow(projectedRow, nullFlags, groupHash);

            // Reset for next row
            inputRow.reset(!selectors.hasProcessing());
            selectors.reset();
        }
    }

    private static byte[][] getPartitionKeyComponentsAsBytes(TableMetadata metadata, DecoratedKey dk)
    {
        ByteBuffer key = dk.getKey();
        if (metadata.partitionKeyColumns().size() != 1 && metadata.partitionKeyType instanceof CompositeType)
        {
            ByteBuffer[] components = ((CompositeType) metadata.partitionKeyType).split(key);
            byte[][] result = new byte[components.length][];
            for (int i = 0; i < components.length; i++)
                result[i] = ByteBufferUtil.getArrayUnsafeNullable(components[i]);
            return result;
        }
        return new byte[][]{ ByteBufferUtil.getArrayUnsafeNullable(key) };
    }

    /**
     * Order the buffered rows in place by the plan's key columns, ascending, leaving the first
     * {@code limit} sort positions holding the rows the caller will materialize.
     *
     * <p>Two strategies, same comparator:
     * <ul>
     *   <li>When a small {@code limit} is present ({@code 0 < limit < rowCount}), select only the
     *       {@code limit} smallest rows with a bounded max-heap of size {@code limit}
     *       (see {@link #selectTopK}).  This is O(n log k) instead of the full sort's O(n log n) and,
     *       for small k over large n, does far fewer compares.</li>
     *   <li>Otherwise (no limit, or a limit at least as large as the row count -- where the full sort
     *       is already optimal, and the window/ROW_NUMBER path which needs the whole buffer ranked)
     *       run introsort over the whole buffer: quicksort with a median-of-three pivot, falling back
     *       to heapsort once the recursion depth passes {@code 2*floor(log2(n))}, and to insertion sort
     *       on small ranges.  This gives O(n log n) worst case and bounded stack depth, so a pre-sorted
     *       or adversarial partition cannot degrade to O(n^2) or overflow the stack.</li>
     * </ul>
     *
     * @param limit the number of leading rows the caller needs, or {@code <= 0} to order the whole
     *              buffer
     */
    /**
     * Arm the transform deadline.  Call this once the partition is read, just before the sort, so the cap
     * measures only the CPU-bound transform (sort + materialize) and not the read.  When the cap is
     * disabled (0 or less), the armed deadline never expires and every check is a no-op.
     */
    private void beginTransform()
    {
        this.transformDeadline = CqlTransformDeadline.arm();
    }

    private void sortRows(int limit)
    {
        transformDeadline.check();
        // Neither strategy is stable, so rows that compare equal on the sort key keep an arena-defined
        // order.  ROW_NUMBER therefore assigns distinct, contiguous ranks over a tie group, but the
        // order within the group is not specified.  This matches SQL ROW_NUMBER, whose result is
        // documented as nondeterministic when the ORDER BY is not unique.  (ROW_NUMBER always takes the
        // full-sort branch below, because its caller passes limit 0.)
        if (!plan.needsSort())
            return;

        int count = buffer.getRowCount();
        if (count < 2)
            return;

        // Bounded top-K: only worthwhile when the caller wants strictly fewer rows than are buffered.
        // At limit >= count every row is returned, so the full sort is already optimal.
        if (limit > 0 && limit < count)
        {
            selectTopK(limit, count);
            return;
        }

        int depthLimit = 2 * (31 - Integer.numberOfLeadingZeros(count)); // 2 * floor(log2(count))
        introSort(0, count - 1, depthLimit);
    }

    /**
     * Select the {@code k} smallest rows (by the plan's key columns) out of {@code n} buffered rows
     * and leave them in the first {@code k} sort positions in ascending order.  O(n log k).
     *
     * <p>Uses the off-heap sort index as the working array: positions {@code [0, k)} hold a max-heap of
     * index entries, so the root (position 0) is the LARGEST of the {@code k} smallest rows seen so far.
     * Every comparison goes through the SAME {@link ArenaRowComparator} the full sort uses -- via
     * {@link #cmp} (heap-internal compares) and one direct {@link ArenaRowComparator#compare} per
     * scanned row -- which reads the packed prefix and only on a tie the key columns.  Heap moves are
     * 12-byte off-heap entry swaps (see {@link ArenaRowBuffer#swapIndex}) and one entry copy on eviction
     * (see {@link ArenaRowBuffer#copyIndex}); the payload never moves.
     */
    private void selectTopK(int k, int n)
    {
        // Seed the heap with the first k rows.  appendRow left order[0..k-1] as the identity, so sort
        // position p already maps to row index p; build a max-heap over those positions.
        for (int start = (k >>> 1) - 1; start >= 0; start--)
            siftDown(0, start, k);

        // Scan the remaining rows.  A row smaller than the current largest kept row (the root) evicts
        // the root; the heap then re-settles so the root is again the largest of the kept k.  Positions
        // [k, n) still hold their append-order entries, so position r maps to row r here.
        for (int r = k; r < n; r++)
        {
            if (((r - k) & CqlTransformDeadline.CHECK_MASK) == 0)
                transformDeadline.check();
            if (comparator.compare(r, 0) < 0)
            {
                buffer.copyIndex(0, r);
                siftDown(0, 0, k);
            }
        }

        // The k winners occupy positions [0, k) as a max-heap.  Heapsort them in place: repeatedly
        // move the current largest to the end of the shrinking heap, leaving positions [0, k) in
        // ascending order so materialize reads them non-decreasing.
        for (int end = k - 1; end > 0; end--)
        {
            swap(0, end);
            siftDown(0, 0, end);
        }
    }

    /**
     * Compare the rows at two sort positions.  The positions index the off-heap sort index; the compare
     * reads each entry's packed prefix and, only on a tie, the underlying rows' key columns.
     */
    private int cmp(int positionA, int positionB)
    {
        return comparator.compare(positionA, positionB);
    }

    /**
     * Swap two sort positions.  This swaps their 12-byte entries in the off-heap sort index; the
     * payload never moves.
     */
    private void swap(int positionA, int positionB)
    {
        buffer.swapIndex(positionA, positionB);
    }

    private void introSort(int low, int high, int depthLimit)
    {
        while (high - low >= INSERTION_SORT_THRESHOLD)
        {
            // One clock read per partition step (each does O(range) work), off the per-compare hot path.
            transformDeadline.check();
            if (depthLimit == 0)
            {
                heapSort(low, high);
                return;
            }
            depthLimit--;

            int pivotIndex = partition(low, high);

            // Recurse into the smaller side and loop on the larger side.  This keeps the recursion
            // depth at O(log n) regardless of pivot quality.
            if (pivotIndex - low < high - pivotIndex)
            {
                introSort(low, pivotIndex - 1, depthLimit);
                low = pivotIndex + 1;
            }
            else
            {
                introSort(pivotIndex + 1, high, depthLimit);
                high = pivotIndex - 1;
            }
        }
        insertionSort(low, high);
    }

    private void insertionSort(int low, int high)
    {
        for (int i = low + 1; i <= high; i++)
        {
            for (int j = i; j > low && cmp(j, j - 1) < 0; j--)
            {
                swap(j, j - 1);
            }
        }
    }

    /**
     * Lomuto partition around a median-of-three pivot.
     * The median of the low, middle, and high slots is chosen as the pivot, which avoids the
     * O(n^2) behaviour a fixed pivot shows on already-sorted input.
     */
    private int partition(int low, int high)
    {
        int mid = low + ((high - low) >>> 1);

        // Order low <= mid <= high, so the median lands at mid.
        if (cmp(mid, low) < 0)
            swap(mid, low);
        if (cmp(high, low) < 0)
            swap(high, low);
        if (cmp(high, mid) < 0)
            swap(high, mid);

        // Move the median to the high position to use as the Lomuto pivot.
        swap(mid, high);
        int pivot = high;
        int i = low - 1;

        for (int j = low; j < high; j++)
        {
            if (cmp(j, pivot) <= 0)
            {
                i++;
                swap(i, j);
            }
        }

        swap(i + 1, high);
        return i + 1;
    }

    private void heapSort(int low, int high)
    {
        int n = high - low + 1;

        // Build a max-heap over [low, high].
        for (int start = (n >>> 1) - 1; start >= 0; start--)
        {
            if ((start & CqlTransformDeadline.CHECK_MASK) == 0)
                transformDeadline.check();
            siftDown(low, start, n);
        }

        // Repeatedly move the max to the end and shrink the heap.
        for (int end = n - 1; end > 0; end--)
        {
            if ((end & CqlTransformDeadline.CHECK_MASK) == 0)
                transformDeadline.check();
            swap(low, low + end);
            siftDown(low, 0, end);
        }
    }

    private void siftDown(int low, int start, int size)
    {
        int root = start;
        while (true)
        {
            int child = 2 * root + 1;
            if (child >= size)
                break;
            if (child + 1 < size && cmp(low + child, low + child + 1) < 0)
                child++;
            if (cmp(low + root, low + child) < 0)
            {
                swap(low + root, low + child);
                root = child;
            }
            else
            {
                break;
            }
        }
    }

    private ResultSet materialize(ResultSet.ResultMetadata resultMetadata, int userLimit, boolean appendWindowRank)
    {
        int count = buffer.getRowCount();
        int limit = (userLimit > 0 && userLimit < count) ? userLimit : count;

        List<List<byte[]>> rows = new ArrayList<>(limit);

        if (appendWindowRank)
        {
            // A ROW_NUMBER query.  The rank is the post-sort position of the row within the full
            // sorted buffer, computed before the LIMIT trims the result.  The output row is the
            // requested columns followed by the rank.  "requested" is the augmented metadata's
            // column count minus the trailing rank column.  The buffer may hold more values than
            // that (columns added only to drive the sort, CASSANDRA-4911), so copy just the first
            // "requested" values, then append the rank as a bigint.  Position i maps to its row
            // through the on-heap sort permutation.
            int requested = resultMetadata.getColumnCount() - 1;
            for (int i = 0; i < limit; i++)
            {
                if ((i & CqlTransformDeadline.CHECK_MASK) == 0)
                    transformDeadline.check();
                List<byte[]> full = buffer.extractRow(i);
                List<byte[]> out = new ArrayList<>(requested + 1);
                for (int j = 0; j < requested; j++)
                    out.add(full.get(j));
                out.add(ByteBufferUtil.getArrayUnsafeNullable(ByteBufferUtil.bytes((long) (i + 1))));
                rows.add(out);
            }
        }
        else
        {
            // Extract in sorted order: position i maps to its row through the off-heap index pointer.
            for (int i = 0; i < limit; i++)
            {
                if ((i & CqlTransformDeadline.CHECK_MASK) == 0)
                    transformDeadline.check();
                rows.add(buffer.extractRow(i));
            }
        }

        return new ResultSet(resultMetadata, rows);
    }

    @Override
    public void close()
    {
        if (queryScratch != null)
        {
            try
            {
                queryScratch.close();
            }
            catch (Exception e)
            {
                logger.warn("Failed to release arena lease", e);
            }
        }
    }
}
