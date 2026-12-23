package org.romanmoravskyi.phd.provenance;

public interface Accumulator<IN, OUT> {

    void add(IN tuple);

    OUT getAggregatedResult();
}

