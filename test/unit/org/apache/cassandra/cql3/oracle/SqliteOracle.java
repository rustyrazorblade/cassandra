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
package org.apache.cassandra.cql3.oracle;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * An in-memory SQLite database used as an independent reference engine for CEP differential tests.
 *
 * <p>The test seeds the same rows into Cassandra and into this oracle, runs the CQL query against
 * Cassandra and the equivalent SQL against the oracle, then compares the two result sets.  SQLite is a
 * separate, mature SQL engine, so a bug shared with a hand-written oracle cannot hide the defect.</p>
 *
 * <p>The oracle is not a full CQL emulator.  It is correct only for the SQL that a test sends it, and
 * only where SQLite and CQL agree on semantics.  The known agreements the CEP tests rely on are:</p>
 * <ul>
 *   <li>INNER JOIN drops a row whose join key is null (null never equals a value).</li>
 *   <li>{@code x IN (SELECT ...)} is true only for a non-null match; a null in the set does not match,
 *       so an all-null inner set yields no rows.</li>
 *   <li>{@code ROW_NUMBER() OVER (ORDER BY c)} assigns 1-based ranks in sort order, nulls first on ASC.</li>
 * </ul>
 *
 * <p>Close the oracle in a finally block or try-with-resources.  It is not thread safe.</p>
 */
public final class SqliteOracle implements AutoCloseable
{
    /** The SQL column types the oracle can decode.  It maps each to the boxed type CQLTester expects. */
    public enum Col
    {
        INT,     // CQL int    -> Integer
        BIGINT,  // CQL bigint -> Long
        TEXT,    // CQL text   -> String
        DOUBLE,  // CQL double -> Double
        BOOLEAN, // CQL boolean -> Boolean (SQLite stores 0 or 1 in an INTEGER column)
        BLOB     // CQL blob   -> lowercase hex String, so a byte sequence compares as plain text
    }

    private final Connection conn;

    public SqliteOracle()
    {
        try
        {
            conn = DriverManager.getConnection("jdbc:sqlite::memory:");
            conn.setAutoCommit(false); // batch inserts commit as one transaction, so a burn stays fast
        }
        catch (SQLException e)
        {
            throw new RuntimeException("Cannot open the SQLite oracle", e);
        }
    }

    /** Runs one DDL statement, for example a CREATE TABLE, and commits it. */
    public void ddl(String sql)
    {
        try (Statement s = conn.createStatement())
        {
            s.execute(sql);
            conn.commit();
        }
        catch (SQLException e)
        {
            throw new RuntimeException("Oracle DDL failed: " + sql, e);
        }
    }

    /**
     * Inserts many rows through one prepared statement in a single transaction.  Each element of
     * {@code rows} binds the statement parameters in order.  A null element value binds SQL NULL.
     */
    public void insert(String sql, List<Object[]> rows)
    {
        try (PreparedStatement ps = conn.prepareStatement(sql))
        {
            for (Object[] row : rows)
            {
                for (int i = 0; i < row.length; i++)
                    ps.setObject(i + 1, row[i]);
                ps.addBatch();
            }
            ps.executeBatch();
            conn.commit();
        }
        catch (SQLException e)
        {
            throw new RuntimeException("Oracle insert failed: " + sql, e);
        }
    }

    /**
     * Runs a query and decodes each row into an Object[] whose element types match {@code cols}, so the
     * result compares directly against a CQLTester result.  A SQL NULL decodes to a Java null.
     */
    public List<Object[]> query(String sql, Col... cols)
    {
        try (Statement s = conn.createStatement();
             ResultSet rs = s.executeQuery(sql))
        {
            List<Object[]> out = new ArrayList<>();
            while (rs.next())
            {
                Object[] row = new Object[cols.length];
                for (int i = 0; i < cols.length; i++)
                    row[i] = decode(rs, i + 1, cols[i]);
                out.add(row);
            }
            return out;
        }
        catch (SQLException e)
        {
            throw new RuntimeException("Oracle query failed: " + sql, e);
        }
    }

    private static Object decode(ResultSet rs, int index, Col col) throws SQLException
    {
        switch (col)
        {
            case INT:
            {
                int v = rs.getInt(index);
                return rs.wasNull() ? null : (Integer) v;
            }
            case BIGINT:
            {
                long v = rs.getLong(index);
                return rs.wasNull() ? null : (Long) v;
            }
            case TEXT:
                return rs.getString(index); // already null when the value is SQL NULL
            case DOUBLE:
            {
                double v = rs.getDouble(index);
                return rs.wasNull() ? null : (Double) v;
            }
            case BOOLEAN:
            {
                boolean v = rs.getBoolean(index); // any non-zero INTEGER reads as true
                return rs.wasNull() ? null : (Boolean) v;
            }
            case BLOB:
            {
                byte[] v = rs.getBytes(index);
                return v == null ? null : toHex(v); // a hex String compares cleanly, like any other text value
            }
            default:
                throw new AssertionError("Unhandled column type " + col);
        }
    }

    /** Formats a byte array as a lowercase hex String, so a blob value compares as plain text. */
    private static String toHex(byte[] bytes)
    {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes)
            sb.append(Character.forDigit((b >> 4) & 0xF, 16)).append(Character.forDigit(b & 0xF, 16));
        return sb.toString();
    }

    @Override
    public void close()
    {
        try
        {
            conn.close();
        }
        catch (SQLException e)
        {
            throw new RuntimeException("Cannot close the SQLite oracle", e);
        }
    }
}
