package org.romanmoravskyi.phd.provenance.strategy;

import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;

import java.util.Collections;
import java.util.Iterator;

public class NoProvenanceAggregateStrategy implements ProvenanceAggregateStrategy {

    @Override
    public <T extends UrdTuple> void addWindowProvenance(T tuple) {
    }

    @Override
    public <T extends UrdTuple> void annotateWindowResult(T tuple) {
    }

    @Override
    public <T extends UrdTuple> Iterator<UrdTuple> provenanceIterator(T tuple) {
        return Collections.emptyIterator();
    }
}
