package org.romanmoravskyi.phd.usecases.storageprovenance.model;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.tuple.BaseTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTupleType;

/**
 * Output of the reading&harr;metadata join. Carries the reading's business fields (via {@link BaseTuple}:
 * key/timestamp/stimulus/provenanceLevel, plus {@code value}), the joined metadata snapshot (or {@code null}
 * while {@code metadataPending}), and its graph provenance node.
 *
 * <p>This is a sibling of {@code SensorReading}: both extend {@link BaseTuple} and implement {@link UrdTuple},
 * and it deliberately does not extend {@code SensorReading}. That keeps the provenance field concretely typed
 * as {@link GraphUrdData} instead of inheriting {@code SensorReading}'s {@code UrdData}-typed field, and avoids
 * field-shadowing the superclass. Flink serializes this type as a POJO and only its {@code urdData} field with
 * Kryo; the job also registers this type with Kryo.
 *
 * <p>The join never alters {@code value}; a late-metadata placeholder ({@code metadataPending=true}) is emitted
 * immediately so the anomaly path never stalls, and the window aggregate produces the same statistics and the same
 * anomaly flag whether or not metadata has arrived.
 */
@Getter
@Setter
public class EnrichedSensorReading extends BaseTuple implements UrdTuple {

    private double value;

    /** {@code true} when no metadata had joined yet: enriched with a placeholder (fanIn=1, no shared subgraph). */
    private boolean metadataPending;

    /** Joined metadata snapshot, as read from the state of the join; {@code null} when pending. */
    private JoinedMetadata joinedMetadata;

    /**
     * Storage hint derived from the broadcast level and stamped by the episode control operator. Rides the enriched
     * tuple through the window so the storage router can consult it; the captured {@code provenanceLevel} stays
     * authoritative for routing.
     */
    private StorageHint storageHint;

    /**
     * The change number of the level in effect when the control operator stamped this tuple. A window belongs to
     * the episode of its first tuple.
     */
    private int episodeSeq;

    /** Concrete type; the getter covariantly implements {@link UrdTuple#getUrdData()}. */
    private GraphUrdData urdData;

    public EnrichedSensorReading() {
        super();
    }

    public EnrichedSensorReading(String sensorId, long timestamp, long stimulus, double value, ProvenanceLevel provenanceLevel) {
        super(timestamp, stimulus, sensorId, provenanceLevel);
        this.value = value;
    }

    @Override
    public void initUrd(UrdTupleType tupleType) {
        urdData = new GraphUrdData();
        urdData.init(tupleType);
    }
}
