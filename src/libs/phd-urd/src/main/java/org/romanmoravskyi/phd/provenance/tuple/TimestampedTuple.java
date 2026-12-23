package org.romanmoravskyi.phd.provenance.tuple;

public interface TimestampedTuple {

    long getTimestamp();

    void setTimestamp(long timestamp);

    long getStimulus();

    void setStimulus(long stimulus);
}
