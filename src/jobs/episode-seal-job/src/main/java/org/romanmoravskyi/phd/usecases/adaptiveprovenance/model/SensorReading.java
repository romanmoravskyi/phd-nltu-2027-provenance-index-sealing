package org.romanmoravskyi.phd.usecases.adaptiveprovenance.model;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.provenance.tuple.BaseTuple;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.model.UrdData;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTupleType;

@Getter
@Setter
public class SensorReading extends BaseTuple implements UrdTuple {

    private double value;
    private UrdData urdData;

    public SensorReading(String sensorId, long timestamp, long stimulus, double value) {
        super(timestamp, stimulus, sensorId, ProvenanceLevel.DETAILED);
        this.value = value;
    }

    @Override
    public void initUrd(UrdTupleType tupleType) {
        urdData = new UrdData();
        urdData.init(tupleType);
    }
}
