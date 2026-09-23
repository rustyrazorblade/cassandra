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
package org.apache.cassandra.cql3;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import com.google.common.collect.ImmutableList;

import org.apache.commons.lang3.builder.ToStringBuilder;
import org.apache.commons.lang3.builder.ToStringStyle;

import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.FunctionContext.RealTimeFunctionContext;
import org.apache.cassandra.cql3.terms.Term;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.transport.CBCodec;
import org.apache.cassandra.transport.CBUtil;
import org.apache.cassandra.transport.ProtocolException;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.CassandraUInt;
import org.apache.cassandra.utils.Pair;

import io.netty.buffer.ByteBuf;

import static org.apache.cassandra.utils.ByteArrayUtil.convertToByteBufferValue;

/**
 * Options for a query.
 */
public abstract class QueryOptions implements RealTimeFunctionContext
{
    public static final QueryOptions DEFAULT = new DefaultQueryOptions(ConsistencyLevel.ONE,
                                                                       Collections.emptyList(),
                                                                       ByteArrayUtil.EMPTY_ARRAY_OF_BYTE_ARRAYS,
                                                                       false,
                                                                       SpecificOptions.DEFAULT,
                                                                       ProtocolVersion.CURRENT);

    public static final CBCodec<QueryOptions> codec = new Codec();

    private static final long UNSET_NOWINSEC = Long.MIN_VALUE;

    // A cache of bind values parsed as JSON, see getJsonColumnValue for details.
    private List<Map<ColumnIdentifier, Term>> jsonValuesCache;

    public static QueryOptions forInternalCalls(ConsistencyLevel consistency, List<ByteBuffer> values)
    {
        return new DefaultQueryOptions(consistency, values, ByteArrayUtil.EMPTY_ARRAY_OF_BYTE_ARRAYS, false, SpecificOptions.DEFAULT, ProtocolVersion.V3);
    }

    public static QueryOptions forInternalCallsWithNowInSec(long nowInSec, ConsistencyLevel consistency, List<ByteBuffer> values)
    {
        return new DefaultQueryOptions(consistency, values, ByteArrayUtil.EMPTY_ARRAY_OF_BYTE_ARRAYS, false, SpecificOptions.DEFAULT.withNowInSec(nowInSec), ProtocolVersion.CURRENT);
    }

    public static QueryOptions forInternalCalls(List<ByteBuffer> values)
    {
        return new DefaultQueryOptions(ConsistencyLevel.ONE, values, ByteArrayUtil.EMPTY_ARRAY_OF_BYTE_ARRAYS, false, SpecificOptions.DEFAULT, ProtocolVersion.V3);
    }

    public static QueryOptions forProtocolVersion(ProtocolVersion protocolVersion)
    {
        return new DefaultQueryOptions(null, null, ByteArrayUtil.EMPTY_ARRAY_OF_BYTE_ARRAYS, true, null, protocolVersion);
    }

    public static QueryOptions create(ConsistencyLevel consistency,
                                      List<ByteBuffer> values,
                                      boolean skipMetadata,
                                      int pageSize,
                                      PagingState pagingState,
                                      ConsistencyLevel serialConsistency,
                                      ProtocolVersion version,
                                      String keyspace)
    {
        return create(consistency, values, skipMetadata, pageSize, pagingState, serialConsistency, version, keyspace, Long.MIN_VALUE, UNSET_NOWINSEC);
    }

    public static QueryOptions create(ConsistencyLevel consistency,
                                      List<ByteBuffer> values,
                                      boolean skipMetadata,
                                      int pageSize,
                                      PagingState pagingState,
                                      ConsistencyLevel serialConsistency,
                                      ProtocolVersion version,
                                      String keyspace,
                                      long timestamp,
                                      long nowInSeconds)
    {
        return new DefaultQueryOptions(consistency,
                                       values,
                                       ByteArrayUtil.EMPTY_ARRAY_OF_BYTE_ARRAYS,
                                       skipMetadata,
                                       new SpecificOptions(pageSize, pagingState, serialConsistency, timestamp, keyspace, nowInSeconds, false),
                                       version);
    }

    public static QueryOptions addColumnSpecifications(QueryOptions options, ImmutableList<ColumnSpecification> columnSpecs)
    {
        return new OptionsWithColumnSpecifications(options, columnSpecs);
    }

    public static QueryOptions withConsistencyLevel(QueryOptions options, ConsistencyLevel consistencyLevel)
    {
        return new OptionsWithConsistencyLevel(options, consistencyLevel);
    }

    public static QueryOptions withPageSize(QueryOptions options, int pageSize)
    {
        return new OptionsWithPageSize(options, pageSize);
    }

    /**
     * Decorates the options with the resolved results of IN-subqueries for a single request.
     *
     * <p>The subquery results are keyed by a per-subquery slot id.  This state MUST ride on the
     * per-request options, never on the cached prepared statement or restriction, because prepared
     * statements are shared across threads.  Research POC (CQL_SUBQUERY_ENABLED).</p>
     */
    public static QueryOptions withSubqueryResults(QueryOptions options, Map<Long, List<ByteBuffer>> results)
    {
        return new OptionsWithSubqueryResults(options, results);
    }

    /**
     * Decorates the options with the resolved build side of a broadcast hash JOIN for a single
     * request.  The build side is fully materialized and hashed at the coordinator before the probe
     * read runs; see {@code SelectStatement.resolveJoin}.  This state MUST ride on the per-request
     * options, never on the cached prepared statement, because prepared statements are shared across
     * threads.  Research POC (CQL_JOIN_ENABLED).
     */
    public static QueryOptions withJoinResult(QueryOptions options, JoinHashTable joinHash)
    {
        return new OptionsWithJoinResult(options, joinHash);
    }

    /**
     * The materialized, hashed build side of a broadcast hash JOIN.  Maps the serialized build-key
     * value to every build row that carries it.  A null build key is never a map entry.  Research POC
     * (CQL_JOIN_ENABLED).
     */
    public static final class JoinHash implements JoinHashTable
    {
        // Exactly one of these is non-null.  rowsByKey is the general ByteBuffer path; primitive is the
        // fixed-width fast path (see SelectStatement.primitiveJoinKeyWidth).
        private final Map<ByteBuffer, List<List<byte[]>>> rowsByKey;
        private final LongJoinHash primitive;

        public JoinHash(Map<ByteBuffer, List<List<byte[]>>> rowsByKey)
        {
            this.rowsByKey = rowsByKey;
            this.primitive = null;
        }

        public JoinHash(LongJoinHash primitive)
        {
            this.primitive = primitive;
            this.rowsByKey = null;
        }

        /** @return true when this hash is keyed on a decoded primitive long instead of a ByteBuffer. */
        public boolean isPrimitive()
        {
            return primitive != null;
        }

        /** @return the build rows that carry {@code key}, or null when the build side has none. */
        public List<List<byte[]>> get(ByteBuffer key)
        {
            return rowsByKey.get(key);
        }

        /** @return the build rows that carry the decoded primitive {@code key}, or null when none. */
        public List<List<byte[]>> get(long key)
        {
            return primitive.get(key);
        }

        // --- JoinHashTable seam: key on the raw serialized bytes, hiding the primitive-vs-general path ---

        @Override
        public List<List<byte[]>> getOrCreate(byte[] keyBytes)
        {
            if (primitive != null)
                return primitive.getOrCreate(JoinHashTable.packJoinKey(keyBytes));
            return rowsByKey.computeIfAbsent(ByteBuffer.wrap(keyBytes), k -> new ArrayList<>());
        }

        @Override
        public List<List<byte[]>> get(byte[] keyBytes)
        {
            if (primitive != null)
                return primitive.get(JoinHashTable.packJoinKey(keyBytes));
            return rowsByKey.get(ByteBuffer.wrap(keyBytes));
        }
    }

    /**
     * A minimal open-addressing long-keyed map for the fixed-width JOIN build side.  It avoids the
     * per-probe {@code ByteBuffer.wrap(...)} allocation and the byte-walk content hash of the general
     * {@code HashMap<ByteBuffer, ...>} path, and it avoids {@code Long} autoboxing on lookup.  Not
     * thread-safe: it is built once on the coordinator and then read-only for the probe.  Research POC
     * (CQL_JOIN_ENABLED).
     */
    public static final class LongJoinHash
    {
        private long[] keys;
        private List<List<byte[]>>[] values;
        private int mask;
        private int size;
        private int resizeAt;
        // Key 0 is the empty-slot sentinel, so it is tracked separately.
        private boolean hasZeroKey;
        private List<List<byte[]>> zeroValue;

        @SuppressWarnings("unchecked")
        public LongJoinHash(int expectedEntries)
        {
            int capacity = tableSizeFor(Math.max(4, expectedEntries) * 2);
            keys = new long[capacity];
            values = (List<List<byte[]>>[]) new List<?>[capacity];
            mask = capacity - 1;
            resizeAt = (capacity * 3) / 4;
        }

        /**
         * @return the row list already stored for {@code key}, creating and inserting an empty list when
         * absent.  Mirrors {@code rowsByKey.computeIfAbsent(k, x -> new ArrayList<>())}.
         */
        public List<List<byte[]>> getOrCreate(long key)
        {
            if (key == 0)
            {
                if (zeroValue == null)
                    zeroValue = new ArrayList<>();
                return zeroValue;
            }

            int slot = slotFor(key);
            if (keys[slot] == key)
                return values[slot];

            List<List<byte[]>> created = new ArrayList<>();
            keys[slot] = key;
            values[slot] = created;
            if (++size >= resizeAt)
                resize();
            return created;
        }

        /** @return the build rows carrying {@code key}, or null when there are none. */
        public List<List<byte[]>> get(long key)
        {
            if (key == 0)
                return zeroValue;

            int slot = slotFor(key);
            return keys[slot] == key ? values[slot] : null;
        }

        // Linear probe to the key's slot, or to the first empty (0) slot.
        private int slotFor(long key)
        {
            int slot = hash(key) & mask;
            while (keys[slot] != 0 && keys[slot] != key)
                slot = (slot + 1) & mask;
            return slot;
        }

        @SuppressWarnings("unchecked")
        private void resize()
        {
            long[] oldKeys = keys;
            List<List<byte[]>>[] oldValues = values;
            int capacity = oldKeys.length * 2;
            keys = new long[capacity];
            values = (List<List<byte[]>>[]) new List<?>[capacity];
            mask = capacity - 1;
            resizeAt = (capacity * 3) / 4;
            for (int i = 0; i < oldKeys.length; i++)
            {
                long k = oldKeys[i];
                if (k != 0)
                {
                    int slot = slotFor(k);
                    keys[slot] = k;
                    values[slot] = oldValues[i];
                }
            }
        }

        // Fibonacci-style bit mix so sequential keys do not cluster.
        private static int hash(long key)
        {
            long h = key * 0x9E3779B97F4A7C15L;
            return (int) (h ^ (h >>> 32));
        }

        private static int tableSizeFor(int n)
        {
            int cap = 4;
            while (cap < n)
                cap <<= 1;
            return cap;
        }
    }

    public abstract ConsistencyLevel getConsistency();
    public abstract List<ByteBuffer> getValues();

    public abstract int getValuesSize();

    public ByteBuffer getValue(int index)
    {
        return getValues().get(index);
    }

    /**
     * to check if it is possible to get values as byte[] instead of ByteBuffer
     * the logic is added as a memory allocation optimization
     * to avoid creating of HeapByteBuffer wrappers for some typical requests
     * getValues method is still in use and must be supported even if true is returned
     */
    public boolean isByteArrayValuesGetSupported()
    {
        return false;
    }

    /**
     * an allocation-optimized version of getValues() method
     */
    public byte[][] getByteArrayValues()
    {
        throw new IllegalStateException("getByteArrayValues() method is not implemented, " +
                                        "isByteArrayValuesGetSupported() must be always checked before invoking this method");
    }

    public abstract boolean skipMetadata();

    /**
     * Returns the term corresponding to column {@code columnName} in the JSON value of bind index {@code bindIndex}.
     *
     * This is functionally equivalent to:
     *   {@code Json.parseJson(UTF8Type.instance.getSerializer().deserialize(getValues().get(bindIndex)), expectedReceivers).get(columnName)}
     * but this caches the result of parsing the JSON, so that while this might be called for multiple columns on the same {@code bindIndex}
     * value, the underlying JSON value is only parsed/processed once.
     *
     * Note: this is a bit more involved in CQL specifics than this class generally is, but as we need to cache this per-query and in an object
     * that is available when we bind values, this is the easiest place to have this.
     *
     * @param bindIndex the index of the bind value that should be interpreted as a JSON value.
     * @param columnName the name of the column we want the value of.
     * @param expectedReceivers the columns expected in the JSON value at index {@code bindIndex}. This is only used when parsing the
     * json initially and no check is done afterwards. So in practice, any call of this method on the same QueryOptions object and with the same
     * {@code bindIndx} values should use the same value for this parameter, but this isn't validated in any way.
     *
     * @return the value correspong to column {@code columnName} in the (JSON) bind value at index {@code bindIndex}. This may return null if the
     * JSON value has no value for this column.
     */
    public Term getJsonColumnValue(int bindIndex, ColumnIdentifier columnName, Collection<ColumnMetadata> expectedReceivers) throws InvalidRequestException
    {
        if (jsonValuesCache == null)
            jsonValuesCache = new ArrayList<>(Collections.<Map<ColumnIdentifier, Term>>nCopies(getValues().size(), null));

        Map<ColumnIdentifier, Term> jsonValue = jsonValuesCache.get(bindIndex);
        if (jsonValue == null)
        {
            ByteBuffer value = getValues().get(bindIndex);
            if (value == null)
                throw new InvalidRequestException("Got null for INSERT JSON values");

            jsonValue = Json.parseJson(UTF8Type.instance.getSerializer().deserialize(value), expectedReceivers);
            jsonValuesCache.set(bindIndex, jsonValue);
        }

        return jsonValue.get(columnName);
    }

    /**
     * Tells whether or not this <code>QueryOptions</code> contains the column specifications for the bound variables.
     * <p>The column specifications will be present only for prepared statements.</p>
     * @return <code>true</code> this <code>QueryOptions</code> contains the column specifications for the bound
     * variables, <code>false</code> otherwise.
     */
    public boolean hasColumnSpecifications()
    {
        return false;
    }

    /**
     * Returns the column specifications for the bound variables (<i>optional operation</i>).
     *
     * <p>The column specifications will be present only for prepared statements.</p>
     *
     * <p>Invoke the {@link #hasColumnSpecifications} method before invoking this method in order to ensure that this
     * <code>QueryOptions</code> contains the column specifications.</p>
     *
     * @return the option names
     * @throws UnsupportedOperationException If this <code>QueryOptions</code> does not contains the column
     * specifications.
     */
    public ImmutableList<ColumnSpecification> getColumnSpecifications()
    {
        throw new UnsupportedOperationException();
    }

    /**  The pageSize for this query. Will be {@code <= 0} if not relevant for the query.  */
    public int getPageSize()
    {
        return getSpecificOptions().pageSize;
    }

    /** The paging state for this query, or null if not relevant. */
    public PagingState getPagingState()
    {
        return getSpecificOptions().state;
    }

    /**  Serial consistency for conditional updates. */
    public ConsistencyLevel getSerialConsistency()
    {
        return getSpecificOptions().serialConsistency;
    }

    public long getTimestamp(QueryState state)
    {
        long tstamp = getSpecificOptions().timestamp;
        return tstamp != Long.MIN_VALUE ? tstamp : state.getTimestamp();
    }

    public long getNowInSeconds(QueryState state)
    {
        long nowInSeconds = getSpecificOptions().nowInSeconds;
        return nowInSeconds != UNSET_NOWINSEC ? nowInSeconds : state.getNowInSeconds();
    }

    public boolean isEligibleForArtificialLatency()
    {
        return getSpecificOptions().eligibleForArtificialLatency;
    }

    /** The keyspace that this query is bound to, or null if not relevant. */
    public String getKeyspace() { return getSpecificOptions().keyspace; }

    public long getNowInSec(long ifNotSet)
    {
        long nowInSec = getSpecificOptions().nowInSeconds;
        return nowInSec != UNSET_NOWINSEC ? nowInSec : ifNotSet;
    }

    /**
     * The protocol version for the query.
     */
    public abstract ProtocolVersion getProtocolVersion();

    // Mainly for the sake of BatchQueryOptions
    abstract SpecificOptions getSpecificOptions();

    abstract ReadThresholds getReadThresholds();

    public boolean isReadThresholdsEnabled()
    {
        return getReadThresholds().isEnabled();
    }

    public long getCoordinatorReadSizeWarnThresholdBytes()
    {
        return getReadThresholds().getCoordinatorReadSizeWarnThresholdBytes();
    }

    public long getCoordinatorReadSizeAbortThresholdBytes()
    {
        return getReadThresholds().getCoordinatorReadSizeFailThresholdBytes();
    }

    public QueryOptions prepare(List<ColumnSpecification> specs)
    {
        return this;
    }

    interface ReadThresholds
    {
        boolean isEnabled();

        long getCoordinatorReadSizeWarnThresholdBytes();

        long getCoordinatorReadSizeFailThresholdBytes();

        static ReadThresholds create()
        {
            // if daemon initialization hasn't happened yet (very common in tests) then ignore
            if (!DatabaseDescriptor.isDaemonInitialized() || !DatabaseDescriptor.getReadThresholdsEnabled())
                return DisabledReadThresholds.INSTANCE;
            return DatabaseDescriptor.getDefaultReadThresholds();
        }
    }

    private enum DisabledReadThresholds implements ReadThresholds
    {
        INSTANCE;

        @Override
        public boolean isEnabled()
        {
            return false;
        }

        @Override
        public long getCoordinatorReadSizeWarnThresholdBytes()
        {
            return -1;
        }

        @Override
        public long getCoordinatorReadSizeFailThresholdBytes()
        {
            return -1;
        }
    }

    public static class DefaultReadThresholds implements ReadThresholds
    {
        private final long warnThresholdBytes;
        private final long abortThresholdBytes;

        public DefaultReadThresholds(DataStorageSpec.LongBytesBound warnThreshold, DataStorageSpec.LongBytesBound abortThreshold)
        {
            this.warnThresholdBytes = warnThreshold == null ? -1 : warnThreshold.toBytes();
            this.abortThresholdBytes = abortThreshold == null ? -1 : abortThreshold.toBytes();
        }

        @Override
        public boolean isEnabled()
        {
            return true;
        }

        @Override
        public long getCoordinatorReadSizeWarnThresholdBytes()
        {
            return warnThresholdBytes;
        }

        @Override
        public long getCoordinatorReadSizeFailThresholdBytes()
        {
            return abortThresholdBytes;
        }
    }

    @Override
    public QueryOptions options()
    {
        return this;
    }

    /**
     * Returns the resolved value list of the IN-subquery bound to the given slot id.
     *
     * <p>Populated only when the request carries subqueries; see {@link #withSubqueryResults}.
     * Research POC (CQL_SUBQUERY_ENABLED).</p>
     */
    public List<ByteBuffer> getSubqueryResult(long slotId)
    {
        throw new IllegalStateException("No subquery results are attached to these query options");
    }

    /**
     * Returns the resolved build side of a broadcast hash JOIN.
     *
     * <p>Populated only when the request carries a JOIN; see {@link #withJoinResult}.  Research POC
     * (CQL_JOIN_ENABLED).</p>
     */
    public JoinHashTable getJoinResult()
    {
        throw new IllegalStateException("No join result is attached to these query options");
    }

    static class DefaultQueryOptions extends QueryOptions
    {
        private final ConsistencyLevel consistency;
        private List<ByteBuffer> values; // initialized on demand
        private final byte[][] valuesAsByteArray;
        private final boolean isByteArrayGetSupported;
        private final boolean skipMetadata;

        private final SpecificOptions options;

        private final transient ProtocolVersion protocolVersion;
        private final transient ReadThresholds readThresholds = ReadThresholds.create();

        DefaultQueryOptions(ConsistencyLevel consistency, List<ByteBuffer> values,
                            byte[][] valuesAsByteArray, boolean skipMetadata,
                            SpecificOptions options, ProtocolVersion protocolVersion)
        {
            this.consistency = consistency;
            this.values = values;
            isByteArrayGetSupported = (values == null);
            this.valuesAsByteArray = valuesAsByteArray;
            this.skipMetadata = skipMetadata;
            this.options = options;
            this.protocolVersion = protocolVersion;
        }

        public ConsistencyLevel getConsistency()
        {
            return consistency;
        }

        public List<ByteBuffer> getValues()
        {
            if (values == null)
            {
                values = new ArrayList<>(valuesAsByteArray.length);
                for (byte[] byteArrayValue : valuesAsByteArray)
                    values.add(convertToByteBufferValue(byteArrayValue));
            }
            return values;
        }

        public int getValuesSize()
        {
            return isByteArrayValuesGetSupported() ? valuesAsByteArray.length : values.size();
        }

        public ByteBuffer getValue(int index)
        {
            if (values != null)
                return values.get(index);

            return convertToByteBufferValue(valuesAsByteArray[index]);
        }

        public boolean isByteArrayValuesGetSupported()
        {
            return isByteArrayGetSupported;
        }

        public byte[][] getByteArrayValues()
        {
            return valuesAsByteArray;
        }

        public boolean skipMetadata()
        {
            return skipMetadata;
        }

        public ProtocolVersion getProtocolVersion()
        {
            return protocolVersion;
        }

        SpecificOptions getSpecificOptions()
        {
            return options;
        }

        @Override
        ReadThresholds getReadThresholds()
        {
            return readThresholds;
        }
    }

    static class QueryOptionsWrapper extends QueryOptions
    {
        protected final QueryOptions wrapped;

        QueryOptionsWrapper(QueryOptions wrapped)
        {
            this.wrapped = wrapped;
        }

        public List<ByteBuffer> getValues()
        {
            return this.wrapped.getValues();
        }

        public ConsistencyLevel getConsistency()
        {
            return wrapped.getConsistency();
        }

        public int getValuesSize()
        {
            return wrapped.getValuesSize();
        }

        public ByteBuffer getValue(int index)
        {
            return this.wrapped.getValue(index);
        }

        public boolean isByteArrayValuesGetSupported()
        {
            return wrapped.isByteArrayValuesGetSupported();
        }

        public byte[][] getByteArrayValues()
        {
            return wrapped.getByteArrayValues();
        }

        public boolean skipMetadata()
        {
            return wrapped.skipMetadata();
        }

        public ProtocolVersion getProtocolVersion()
        {
            return wrapped.getProtocolVersion();
        }

        SpecificOptions getSpecificOptions()
        {
            return wrapped.getSpecificOptions();
        }

        @Override
        ReadThresholds getReadThresholds()
        {
            return wrapped.getReadThresholds();
        }

        @Override
        public QueryOptions prepare(List<ColumnSpecification> specs)
        {
            wrapped.prepare(specs);
            return this;
        }

        @Override
        public List<ByteBuffer> getSubqueryResult(long slotId)
        {
            return wrapped.getSubqueryResult(slotId);
        }

        @Override
        public JoinHashTable getJoinResult()
        {
            return wrapped.getJoinResult();
        }
    }

    static class OptionsWithConsistencyLevel extends QueryOptionsWrapper
    {
        private final ConsistencyLevel consistencyLevel;

        OptionsWithConsistencyLevel(QueryOptions wrapped, ConsistencyLevel consistencyLevel)
        {
            super(wrapped);
            this.consistencyLevel = consistencyLevel;
        }

        @Override
        public ConsistencyLevel getConsistency()
        {
            return consistencyLevel;
        }
    }

    static class OptionsWithPageSize extends QueryOptionsWrapper
    {
        private final int pageSize;

        OptionsWithPageSize(QueryOptions wrapped, int pageSize)
        {
            super(wrapped);
            this.pageSize = pageSize;
        }

        @Override
        public int getPageSize()
        {
            return pageSize;
        }
    }

    /**
     * <code>QueryOptions</code> decorator that carries the resolved results of IN-subqueries for a
     * single request, keyed by slot id.  Research POC (CQL_SUBQUERY_ENABLED).
     */
    static class OptionsWithSubqueryResults extends QueryOptionsWrapper
    {
        private final Map<Long, List<ByteBuffer>> results;

        OptionsWithSubqueryResults(QueryOptions wrapped, Map<Long, List<ByteBuffer>> results)
        {
            super(wrapped);
            this.results = results;
        }

        @Override
        public List<ByteBuffer> getSubqueryResult(long slotId)
        {
            List<ByteBuffer> resolved = results.get(slotId);
            if (resolved == null)
                throw new IllegalStateException("Subquery slot " + slotId + " was not resolved before execution");
            return resolved;
        }
    }

    /**
     * <code>QueryOptions</code> decorator that carries the resolved build side of a broadcast hash
     * JOIN for a single request.  Research POC (CQL_JOIN_ENABLED).
     */
    static class OptionsWithJoinResult extends QueryOptionsWrapper
    {
        private final JoinHashTable joinHash;

        OptionsWithJoinResult(QueryOptions wrapped, JoinHashTable joinHash)
        {
            super(wrapped);
            this.joinHash = joinHash;
        }

        @Override
        public JoinHashTable getJoinResult()
        {
            return joinHash;
        }
    }

    /**
     * <code>QueryOptions</code> decorator that provides access to the column specifications.
     */
    static class OptionsWithColumnSpecifications extends QueryOptionsWrapper
    {
        private final ImmutableList<ColumnSpecification> columnSpecs;

        OptionsWithColumnSpecifications(QueryOptions wrapped, ImmutableList<ColumnSpecification> columnSpecs)
        {
            super(wrapped);
            this.columnSpecs = columnSpecs;
        }

        @Override
        public boolean hasColumnSpecifications()
        {
            return true;
        }

        @Override
        public ImmutableList<ColumnSpecification> getColumnSpecifications()
        {
            return columnSpecs;
        }
    }

    static class OptionsWithNames extends QueryOptionsWrapper
    {
        private final List<String> names;
        private List<ByteBuffer> orderedValues;

        OptionsWithNames(DefaultQueryOptions wrapped, List<String> names)
        {
            super(wrapped);
            this.names = names;
        }

        @Override
        public QueryOptions prepare(List<ColumnSpecification> specs)
        {
            super.prepare(specs);

            orderedValues = new ArrayList<>(specs.size());
            for (int i = 0; i < specs.size(); i++)
            {
                String name = specs.get(i).name.toString();
                for (int j = 0; j < names.size(); j++)
                {
                    if (name.equals(names.get(j)))
                    {
                        orderedValues.add(wrapped.getValues().get(j));
                        break;
                    }
                }
            }
            return this;
        }

        @Override
        public List<ByteBuffer> getValues()
        {
            assert orderedValues != null; // We should have called prepare first!
            return orderedValues;
        }
    }

    // Options that are likely to not be present in most queries
    static class SpecificOptions
    {
        private static final SpecificOptions DEFAULT = new SpecificOptions(-1, null, null, Long.MIN_VALUE, null, UNSET_NOWINSEC, false);

        private final int pageSize;
        private final PagingState state;
        private final ConsistencyLevel serialConsistency;
        private final long timestamp;
        private final String keyspace;
        private final long nowInSeconds;
        private final boolean eligibleForArtificialLatency;

        private SpecificOptions(int pageSize,
                                PagingState state,
                                ConsistencyLevel serialConsistency,
                                long timestamp,
                                String keyspace,
                                long nowInSeconds,
                                boolean eligibleForArtificialLatency)
        {
            this.pageSize = pageSize;
            this.state = state;
            this.serialConsistency = serialConsistency == null ? ConsistencyLevel.SERIAL : serialConsistency;
            this.timestamp = timestamp;
            this.keyspace = keyspace;
            this.nowInSeconds = nowInSeconds;
            this.eligibleForArtificialLatency = eligibleForArtificialLatency;
        }

        public SpecificOptions withNowInSec(long nowInSec)
        {
            return new SpecificOptions(pageSize, state, serialConsistency, timestamp, keyspace, nowInSec, eligibleForArtificialLatency);
        }
    }

    static class Codec implements CBCodec<QueryOptions>
    {
        enum Flag
        {
            // The order of that enum matters!!
            VALUES,
            SKIP_METADATA,
            PAGE_SIZE,
            PAGING_STATE,
            SERIAL_CONSISTENCY,
            TIMESTAMP,
            NAMES_FOR_VALUES,
            KEYSPACE,
            NOW_IN_SECONDS,
            ELIGIBLE_FOR_ARTIFICIAL_LATENCY,
            ;

            private final int mask;

            Flag()
            {
                this.mask = 1 << this.ordinal();
            }

            public static int none()
            {
                return 0;
            }

            public static boolean isEmpty(int flags)
            {
                return flags == 0;
            }

            public static int add(int flags, Flag flagToAdd)
            {
                flags |= flagToAdd.mask;
                return flags;
            }

            public static int remove(int flags, Flag flagToRemove)
            {
                flags &= ~ flagToRemove.mask;
                return flags;
            }

            public static boolean contains(long flags, Flag flag)
            {
                return (flags & flag.mask) != 0;
            }
        }

        public QueryOptions decode(ByteBuf body, ProtocolVersion version)
        {
            ConsistencyLevel consistency = CBUtil.readConsistencyLevel(body);
            int flags = version.isGreaterOrEqualTo(ProtocolVersion.V5)
                        ? (int)body.readUnsignedInt()
                        : (int)body.readUnsignedByte();

            byte[][] values = ByteArrayUtil.EMPTY_ARRAY_OF_BYTE_ARRAYS;
            List<String> names = null;
            if (Flag.contains(flags, Flag.VALUES))
            {
                if (Flag.contains(flags, Flag.NAMES_FOR_VALUES))
                {
                    Pair<List<String>, byte[][]> namesAndValues = CBUtil.readNameAndValueListAsByteArrays(body, version);
                    names = namesAndValues.left;
                    values = namesAndValues.right;
                }
                else
                {
                    values = CBUtil.readValueListAsByteArrays(body, version);
                }
            }

            boolean skipMetadata = Flag.contains(flags, Flag.SKIP_METADATA);
            flags = Flag.remove(flags, Flag.VALUES);
            flags = Flag.remove(flags, Flag.SKIP_METADATA);

            SpecificOptions options = SpecificOptions.DEFAULT;
            if (!Flag.isEmpty(flags))
            {
                int pageSize = Flag.contains(flags, Flag.PAGE_SIZE) ? body.readInt() : -1;
                PagingState pagingState = Flag.contains(flags, Flag.PAGING_STATE) ? PagingState.deserialize(CBUtil.readValueNoCopy(body), version) : null;
                ConsistencyLevel serialConsistency = Flag.contains(flags, Flag.SERIAL_CONSISTENCY) ? CBUtil.readConsistencyLevel(body) : ConsistencyLevel.SERIAL;
                long timestamp = Long.MIN_VALUE;
                if (Flag.contains(flags, Flag.TIMESTAMP))
                {
                    long ts = body.readLong();
                    if (ts == Long.MIN_VALUE)
                        throw new ProtocolException(String.format("Out of bound timestamp, must be in [%d, %d] (got %d)", Long.MIN_VALUE + 1, Long.MAX_VALUE, ts));
                    timestamp = ts;
                }
                String keyspace = Flag.contains(flags, Flag.KEYSPACE) ? CBUtil.readString(body) : null;
                long nowInSeconds = Flag.contains(flags, Flag.NOW_IN_SECONDS) ? CassandraUInt.toLong(body.readInt())
                                                                              : UNSET_NOWINSEC;
                boolean eligibleForArtificialLatency = Flag.contains(flags, Flag.ELIGIBLE_FOR_ARTIFICIAL_LATENCY);
                options = new SpecificOptions(pageSize, pagingState, serialConsistency, timestamp, keyspace, nowInSeconds, eligibleForArtificialLatency);
            }

            DefaultQueryOptions opts = new DefaultQueryOptions(consistency, null, values, skipMetadata, options, version);
            return names == null ? opts : new OptionsWithNames(opts, names);
        }

        public void encode(QueryOptions options, ByteBuf dest, ProtocolVersion version)
        {
            CBUtil.writeConsistencyLevel(options.getConsistency(), dest);

            int flags = gatherFlags(options, version);
            if (version.isGreaterOrEqualTo(ProtocolVersion.V5))
                dest.writeInt(flags);
            else
                dest.writeByte((byte) flags);

            if (Flag.contains(flags, Flag.VALUES))
                CBUtil.writeValueList(options.getValues(), dest);
            if (Flag.contains(flags, Flag.PAGE_SIZE))
                dest.writeInt(options.getPageSize());
            if (Flag.contains(flags, Flag.PAGING_STATE))
                CBUtil.writeValue(options.getPagingState().serialize(version), dest);
            if (Flag.contains(flags, Flag.SERIAL_CONSISTENCY))
                CBUtil.writeConsistencyLevel(options.getSerialConsistency(), dest);
            if (Flag.contains(flags, Flag.TIMESTAMP))
                dest.writeLong(options.getSpecificOptions().timestamp);
            if (Flag.contains(flags, Flag.KEYSPACE))
                CBUtil.writeAsciiString(options.getSpecificOptions().keyspace, dest);
            if (Flag.contains(flags, Flag.NOW_IN_SECONDS))
                dest.writeInt(CassandraUInt.fromLong(options.getSpecificOptions().nowInSeconds));

            // Note that we don't really have to bother with NAMES_FOR_VALUES server side,
            // and in fact we never really encode QueryOptions, only decode them, so we
            // don't bother.
        }

        public int encodedSize(QueryOptions options, ProtocolVersion version)
        {
            int size = 0;

            size += CBUtil.sizeOfConsistencyLevel(options.getConsistency());

            int flags = gatherFlags(options, version);
            size += (version.isGreaterOrEqualTo(ProtocolVersion.V5) ? 4 : 1);

            if (Flag.contains(flags, Flag.VALUES))
                size += CBUtil.sizeOfValueList(options.getValues());
            if (Flag.contains(flags, Flag.PAGE_SIZE))
                size += 4;
            if (Flag.contains(flags, Flag.PAGING_STATE))
                size += CBUtil.sizeOfValue(options.getPagingState().serializedSize(version));
            if (Flag.contains(flags, Flag.SERIAL_CONSISTENCY))
                size += CBUtil.sizeOfConsistencyLevel(options.getSerialConsistency());
            if (Flag.contains(flags, Flag.TIMESTAMP))
                size += 8;
            if (Flag.contains(flags, Flag.KEYSPACE))
                size += CBUtil.sizeOfAsciiString(options.getSpecificOptions().keyspace);
            if (Flag.contains(flags, Flag.NOW_IN_SECONDS))
                size += 4;

            return size;
        }

        private int gatherFlags(QueryOptions options, ProtocolVersion version)
        {
            int flags = Flag.none();
            if (options.getValues().size() > 0)
                flags = Flag.add(flags, Flag.VALUES);
            if (options.skipMetadata())
                flags = Flag.add(flags, Flag.SKIP_METADATA);
            if (options.getPageSize() >= 0)
                flags = Flag.add(flags, Flag.PAGE_SIZE);
            if (options.getPagingState() != null)
                flags = Flag.add(flags, Flag.PAGING_STATE);
            if (options.getSerialConsistency() != ConsistencyLevel.SERIAL)
                flags = Flag.add(flags, Flag.SERIAL_CONSISTENCY);
            if (options.getSpecificOptions().timestamp != Long.MIN_VALUE)
                flags = Flag.add(flags, Flag.TIMESTAMP);

            if (version.isGreaterOrEqualTo(ProtocolVersion.V5))
            {
                if (options.getSpecificOptions().keyspace != null)
                    flags = Flag.add(flags, Flag.KEYSPACE);
                if (options.getSpecificOptions().nowInSeconds != UNSET_NOWINSEC)
                    flags = Flag.add(flags, Flag.NOW_IN_SECONDS);
            }

            return flags;
        }
    }
    
    @Override
    public String toString()
    {
        return ToStringBuilder.reflectionToString(this, ToStringStyle.SHORT_PREFIX_STYLE);
    }
}
