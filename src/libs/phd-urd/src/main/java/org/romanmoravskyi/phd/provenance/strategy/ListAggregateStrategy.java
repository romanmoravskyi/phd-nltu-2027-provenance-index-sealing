package org.romanmoravskyi.phd.provenance.strategy;

import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTupleType;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

public class ListAggregateStrategy implements ProvenanceAggregateStrategy {
    private final List<UrdTuple> provenance = new ArrayList<>();

    public <T extends UrdTuple> void addWindowProvenance(T tuple) {
        this.provenance.add(tuple);
    }

    public <T extends UrdTuple> void annotateWindowResult(T tuple) {
        tuple.initUrd(UrdTupleType.AGGREGATE);
        tuple.getUrdData().setAggregateListProvenance(this.provenance);
    }

    public <T extends UrdTuple> Iterator<UrdTuple> provenanceIterator(T tuple) {
        return tuple.getUrdData().getAggregateListProvenance().iterator();
    }
}
