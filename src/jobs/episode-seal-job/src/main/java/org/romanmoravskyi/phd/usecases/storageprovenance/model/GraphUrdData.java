package org.romanmoravskyi.phd.usecases.storageprovenance.model;

import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import org.romanmoravskyi.phd.provenance.model.UrdData;

import java.util.List;

/**
 * Graph-structured provenance payload. Extends {@link UrdData} of the library additively, so it flows through
 * the shared {@code ProvenanceAggregateStrategy}/{@code Accumulator} interfaces unchanged, while adding the
 * graph fields the storage method needs.
 *
 * <p>All three added fields are non-transient (unlike {@link UrdData#getAggregateListProvenance()}, which is
 * transient and survives only via operator chaining). {@code EnrichedSensorReading} declares its provenance
 * field with this concrete type and this class is registered with Kryo by the job, so the subclass adds no new
 * serialization surprises on the {@code keyBy} shuffle.
 */
@Getter
@Setter
@ToString(callSuper = true)
public class GraphUrdData extends UrdData {

    /** UIDs of the parent tuples that this node was derived from. */
    private List<Long> parentRefs;

    /** {@code sharedSubgraphId} (content hash), {@code depth}, {@code fanIn}. */
    private ProvenanceGraphMeta graphMetadata;

    /** SOURCE / MAP / JOIN / AGGREGATE. */
    private GraphTupleKind kind;

    public GraphUrdData() {
        super();
    }
}
