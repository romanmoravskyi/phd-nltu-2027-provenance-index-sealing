package org.romanmoravskyi.phd.provenance.strategy;

import org.romanmoravskyi.phd.provenance.model.SummaryProvenance;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTupleType;

import java.util.Collections;
import java.util.Iterator;

public class SummaryAggregateStrategy implements ProvenanceAggregateStrategy {

    private int tupleCount = 0;

    @Override
    public <T extends UrdTuple> void addWindowProvenance(T tuple) {
        tupleCount++;
    }

    @Override
    public <T extends UrdTuple> void annotateWindowResult(T tuple) {
        tuple.initUrd(UrdTupleType.AGGREGATE);
        tuple.getUrdData().setSummaryProvenance(new SummaryProvenance(tupleCount));
    }

    @Override
    public <T extends UrdTuple> Iterator<UrdTuple> provenanceIterator(T tuple) {
        return Collections.emptyIterator();
    }
}
