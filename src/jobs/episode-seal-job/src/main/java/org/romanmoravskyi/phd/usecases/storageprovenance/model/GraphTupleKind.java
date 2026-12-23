package org.romanmoravskyi.phd.usecases.storageprovenance.model;

/**
 * Kind of a node in the provenance DAG. This is the job's own graph-node classification, used across the
 * {@code storageprovenance} subpackages (hence public), and is deliberately not the
 * {@code org.romanmoravskyi.phd.provenance.tuple.UrdTupleType} of the library (which it uses for its own
 * traversal bookkeeping). Keeping them separate lets the graph model evolve without touching the library.
 */
public enum GraphTupleKind {
    SOURCE,
    MAP,
    JOIN,
    AGGREGATE
}
