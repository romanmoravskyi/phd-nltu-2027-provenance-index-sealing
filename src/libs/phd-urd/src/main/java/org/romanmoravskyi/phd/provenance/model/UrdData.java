package org.romanmoravskyi.phd.provenance.model;

import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import org.romanmoravskyi.phd.provenance.tuple.TimestampedUIDTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTupleType;

import java.util.Collection;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

@ToString
public class UrdData {

    @Setter
    @Getter
    private long uid;

    @Setter
    @Getter
    private UrdTuple U1;

    @Setter
    @Getter
    private UrdTuple U2;

    private final AtomicReference<UrdTuple> next = new AtomicReference<>();

    @Setter
    @Getter
    private UrdTupleType tupleType;

    @Setter
    @Getter
    private Collection<TimestampedUIDTuple> provenance;

    @Setter
    @Getter
    // Only used with ListAggregateStrategy and never serialized
    private transient Collection<UrdTuple> aggregateListProvenance;

    @Setter
    @Getter
    private SummaryProvenance summaryProvenance;

    public void init(UrdTupleType type) {
        setTupleType(type);
    }

    public UrdTuple getNext() {
        return next.get();
    }

    public void setNext(UrdTuple next) {
        this.next.set(next);
    }

    public boolean trySetNext(UrdTuple expect, UrdTuple next) {
        return this.next.compareAndSet(expect, next);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        UrdData that = (UrdData) o;
        return Objects.equals(uid, that.uid);
    }

    @Override
    public int hashCode() {
        return Objects.hash(uid, tupleType);
    }
}
