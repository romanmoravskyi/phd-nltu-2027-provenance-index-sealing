package org.romanmoravskyi.phd.provenance;


import org.romanmoravskyi.phd.provenance.strategy.ProvenanceAggregateStrategy;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;

import java.io.Serializable;
import java.util.function.Supplier;

public abstract class UrdAccumulator <IN extends UrdTuple, OUT extends UrdTuple> implements Serializable, Accumulator<IN, OUT> {
    private final ProvenanceAggregateStrategy strategy;

    public UrdAccumulator(Supplier<ProvenanceAggregateStrategy> strategySupplier) {
        this.strategy = strategySupplier.get();
    }

    public final void add(IN tuple) {
        this.strategy.addWindowProvenance(tuple);
        this.doAdd(tuple);
    }

    protected abstract void doAdd(IN var1);

    public final OUT getAggregatedResult() {
        OUT result = this.doGetAggregatedResult();
        this.strategy.annotateWindowResult(result);
        return result;
    }

    protected abstract OUT doGetAggregatedResult();
}
