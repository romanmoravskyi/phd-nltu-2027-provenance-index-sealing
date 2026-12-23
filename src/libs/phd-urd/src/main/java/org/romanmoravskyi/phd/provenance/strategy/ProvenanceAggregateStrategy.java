package org.romanmoravskyi.phd.provenance.strategy;

import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;

import java.io.Serializable;
import java.util.Iterator;

public interface ProvenanceAggregateStrategy extends Serializable {

    <T extends UrdTuple> void addWindowProvenance(T tuple);

    <T extends UrdTuple> void annotateWindowResult(T tuple);

    <T extends UrdTuple> Iterator<UrdTuple> provenanceIterator(T tuple);
}
