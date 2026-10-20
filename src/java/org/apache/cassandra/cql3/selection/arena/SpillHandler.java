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

/**
 * Seam invoked when a scratch space cannot hold the bytes a query asks it to hold.
 *
 * <p>This is only a seam for a later spill step.  The default implementation ({@link #THROW})
 * reproduces today's behaviour exactly: it throws the {@link ArenaCapacityException} the caller
 * built.  The caller builds the exception, so the overflow message stays at the call site that
 * knows which limit was hit.  A later step replaces the default with a handler that spills the
 * operation to disk instead of failing.
 */
public interface SpillHandler
{
    /**
     * React to an overflow.  The default rethrows, so a query that runs out of budget fails with the
     * same message as before.
     *
     * <p>Contract: this method must NOT return normally.  It must either throw (the default) or, in a
     * later spill step, divert the row somewhere other than the current window and stop the caller from
     * writing it.  {@link ArenaRowBuffer#appendRow} calls this at each capacity guard and treats a normal
     * return as a defect (it throws {@link IllegalStateException}) rather than falling through and writing
     * into the sort-index region, which would corrupt the window.
     *
     * @param overflow the fully-built capacity error for the limit that was hit
     */
    void onOverflow(ArenaCapacityException overflow) throws ArenaCapacityException;

    /** The default: throw, exactly as the code did before the seam existed. */
    SpillHandler THROW = overflow -> { throw overflow; };
}
