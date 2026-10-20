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
package org.apache.cassandra.flight;

import java.nio.ByteBuffer;
import java.util.List;

import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;

import org.apache.cassandra.db.marshal.AbstractType;

/**
 * Writes rows of serialized CQL values into a {@link VectorSchemaRoot}, one {@link ArrowValueWriter} per
 * column.  The caller owns the root.  Every batch is written into the same vectors: {@link #reset} keeps
 * their buffers, which grow to the largest batch and are not allocated again.
 */
public final class ArrowRowWriter
{
    private final VectorSchemaRoot root;
    private final ArrowValueWriter[] writers;
    private int rows;

    /** The root's fields must come from {@link ArrowTypeMapping} for the given CQL types, in order. */
    public ArrowRowWriter(VectorSchemaRoot root, List<AbstractType<?>> types)
    {
        if (root.getFieldVectors().size() != types.size())
            throw new IllegalArgumentException("Expected " + root.getFieldVectors().size() + " types, got " + types.size());
        this.root = root;
        this.writers = new ArrowValueWriter[types.size()];
        for (int i = 0; i < writers.length; i++)
            writers[i] = ArrowValueWriter.create(types.get(i), root.getVector(i));
    }

    public void writeRow(List<ByteBuffer> values)
    {
        for (int i = 0; i < writers.length; i++)
            writers[i].write(rows, values.get(i));
        rows++;
    }

    public int rowCount()
    {
        return rows;
    }

    /** The writer of a column, to write the row at {@link #rowCount} one value at a time. */
    ArrowValueWriter writer(int column)
    {
        return writers[column];
    }

    /** The row at {@link #rowCount} has a value or a null in every column, written through {@link #writer}. */
    void rowWritten()
    {
        rows++;
    }

    /** Sets the row count on the root; call before the root is sent or read. */
    public VectorSchemaRoot finish()
    {
        root.setRowCount(rows);
        return root;
    }

    /**
     * Starts the next batch in the same vectors, from row 0.  Call it after the last batch was sent:
     * the Flight stream copies a batch when it sends it, so its buffers can be written again.
     */
    public void reset()
    {
        rows = 0;
        for (FieldVector vector : root.getFieldVectors())
            restart(vector);
    }

    /**
     * Forgets the last value set in a variable-width or list vector and in its children.  Every value
     * and null is written again, but a null in a variable-width vector does not move its last set
     * index, so a stale one would make the next value start at an offset of the old batch.
     */
    private static void restart(FieldVector vector)
    {
        if (vector instanceof BaseVariableWidthVector)
            ((BaseVariableWidthVector) vector).setLastSet(-1);
        else if (vector instanceof ListVector)
            ((ListVector) vector).setLastSet(-1);
        for (FieldVector child : vector.getChildrenFromFields())
            restart(child);
    }
}
