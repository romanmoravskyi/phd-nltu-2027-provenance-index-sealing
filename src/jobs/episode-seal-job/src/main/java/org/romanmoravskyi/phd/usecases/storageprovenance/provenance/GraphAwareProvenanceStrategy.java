package org.romanmoravskyi.phd.usecases.storageprovenance.provenance;

import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.model.UrdData;
import org.romanmoravskyi.phd.provenance.strategy.ListAggregateStrategy;
import org.romanmoravskyi.phd.provenance.strategy.NoProvenanceAggregateStrategy;
import org.romanmoravskyi.phd.provenance.strategy.ProvenanceAggregateStrategy;
import org.romanmoravskyi.phd.provenance.strategy.SummaryAggregateStrategy;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphTupleKind;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphUrdData;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.ProvenanceGraphMeta;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * Graph-aware window strategy. It picks and locks one level strategy of the library per window
 * ({@link ListAggregateStrategy} = DETAILED, {@link SummaryAggregateStrategy} = SUMMARY,
 * {@link NoProvenanceAggregateStrategy} = NONE), so the level-specific capture is the library's. On top of that
 * it observes each window input's {@link GraphUrdData} to build the aggregate's graph node:
 * {@code kind = AGGREGATE}, {@code depth = maxParentDepth + 1}, {@code fanIn = window tuple count},
 * {@code parentRefs =} the input UIDs, and {@code sharedSubgraphId =} the shared-block hash (location block,
 * firmware version and update time).
 *
 * <p>At NONE the delegate does not initialize the result's {@code UrdData} (no lineage), so no graph annotation
 * is applied and a null dereference is avoided. The process function skips the provenance side output at NONE,
 * so the alert path still fires.
 */
public class GraphAwareProvenanceStrategy implements ProvenanceAggregateStrategy {

    private ProvenanceAggregateStrategy delegate;

    // Per-window graph accumulation (reset with each new strategy instance = each new window).
    private final List<Long> parentRefs = new ArrayList<>();
    private int tupleCount = 0;
    private int maxParentDepth = 0;
    private String sharedSubgraphId = null;

    public void initialize(ProvenanceLevel provenanceLevel) {
        if (isInitialized()) {
            throw new IllegalStateException("GraphAwareProvenanceStrategy is already initialized");
        }
        delegate = switch (provenanceLevel) {
            case DETAILED -> new ListAggregateStrategy();
            case SUMMARY -> new SummaryAggregateStrategy();
            case NONE -> new NoProvenanceAggregateStrategy();
        };
    }

    public boolean isInitialized() {
        return delegate != null;
    }

    @Override
    public <T extends UrdTuple> void addWindowProvenance(T tuple) {
        validateState();
        delegate.addWindowProvenance(tuple);

        UrdData urdData = tuple.getUrdData();
        if (urdData instanceof GraphUrdData graph) {
            tupleCount++;
            parentRefs.add(graph.getUid());
            ProvenanceGraphMeta meta = graph.getGraphMetadata();
            if (meta != null) {
                maxParentDepth = Math.max(maxParentDepth, meta.getDepth());
                if (sharedSubgraphId == null && meta.getSharedSubgraphId() != null) {
                    sharedSubgraphId = meta.getSharedSubgraphId();
                }
            }
        }
    }

    @Override
    public <T extends UrdTuple> void annotateWindowResult(T tuple) {
        validateState();
        // Shared level strategy first: initializes the result's GraphUrdData (DETAILED/SUMMARY) and
        // sets the list/summary payload. At NONE this is a no-op and leaves urdData null.
        delegate.annotateWindowResult(tuple);

        UrdData urdData = tuple.getUrdData();
        if (urdData instanceof GraphUrdData graph) {
            graph.setKind(GraphTupleKind.AGGREGATE);
            graph.setParentRefs(new ArrayList<>(parentRefs));
            graph.setGraphMetadata(new ProvenanceGraphMeta(sharedSubgraphId, maxParentDepth + 1, tupleCount));
        }
    }

    @Override
    public <T extends UrdTuple> Iterator<UrdTuple> provenanceIterator(T tuple) {
        validateState();
        return delegate.provenanceIterator(tuple);
    }

    private void validateState() {
        if (delegate == null) {
            throw new IllegalStateException("GraphAwareProvenanceStrategy is not initialized");
        }
    }
}
