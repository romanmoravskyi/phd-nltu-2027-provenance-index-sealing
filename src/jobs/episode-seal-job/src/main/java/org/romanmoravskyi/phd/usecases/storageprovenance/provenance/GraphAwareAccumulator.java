/*
 * Copyright 2026 Roman Moravskyi
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * Derived from Ananke/GeneaLog (https://github.com/dmpalyvos/ananke), Apache License 2.0,
 * through UrdAccumulator of the phd-urd library; modified.
 */
package org.romanmoravskyi.phd.usecases.storageprovenance.provenance;

import org.romanmoravskyi.phd.provenance.Accumulator;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;

import java.io.Serializable;

/**
 * Accumulator that locks one provenance level for the whole window (the level of the first tuple), then
 * delegates capture to a {@link GraphAwareProvenanceStrategy}, which also builds the graph node
 * ({@code GraphUrdData}).
 */
public abstract class GraphAwareAccumulator<IN extends UrdTuple, OUT extends UrdTuple> implements Serializable, Accumulator<IN, OUT> {

    private final GraphAwareProvenanceStrategy strategy;

    public GraphAwareAccumulator(GraphAwareProvenanceStrategy strategy) {
        this.strategy = strategy;
    }

    public final void add(IN tuple) {
        if (!this.strategy.isInitialized()) {
            this.strategy.initialize(tuple.getProvenanceLevel());
        }

        this.strategy.addWindowProvenance(tuple);
        this.doAdd(tuple);
    }

    protected abstract void doAdd(IN tuple);

    public final OUT getAggregatedResult() {
        OUT result = this.doGetAggregatedResult();
        this.strategy.annotateWindowResult(result);
        return result;
    }

    protected abstract OUT doGetAggregatedResult();
}
