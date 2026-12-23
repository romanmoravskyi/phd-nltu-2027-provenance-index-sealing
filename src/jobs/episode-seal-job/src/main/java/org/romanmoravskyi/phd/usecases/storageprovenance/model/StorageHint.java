package org.romanmoravskyi.phd.usecases.storageprovenance.model;

import org.romanmoravskyi.phd.provenance.ProvenanceLevel;

/**
 * Storage hint. Derived from the broadcast {@link ProvenanceLevel} by the episode control operator and stamped
 * on every {@link EnrichedSensorReading}, so the storage router sees the intended tier alongside the data
 * instead of having to consult the control stream.
 *
 * <p>This is the data-side half of the design; the other half is {@code StorageLifecycleCoordinator}, which
 * calls OpenSearch while the level is DETAILED. Neither touches the shared {@code ProvenanceControlMessage}: the hint
 * is a local enum derived from the level.
 *
 * <p><b>Not authoritative for routing.</b> The router routes by the captured {@code ProvenanceLevel}; the hint
 * is consulted only as a fallback when that level is absent (a defensive path for a broken chain or replay).
 * {@link #fromLevel} and {@link #expectedLevel()} are exact inverses, so the fallback is lossless.
 */
public enum StorageHint {

    /** DETAILED capture is expected: route to the hot detailed tier. */
    EXPECT_DETAILED,

    /** SUMMARY capture is expected: route to the warm summary tier. */
    EXPECT_SUMMARY,

    /** NONE: nothing is captured, so nothing is stored. */
    EXPECT_NONE;

    /** Derive the hint from a captured level; a {@code null} level maps to the safe {@link #EXPECT_DETAILED}. */
    public static StorageHint fromLevel(ProvenanceLevel level) {
        if (level == null) {
            return EXPECT_DETAILED;
        }
        return switch (level) {
            case DETAILED -> EXPECT_DETAILED;
            case SUMMARY -> EXPECT_SUMMARY;
            case NONE -> EXPECT_NONE;
        };
    }

    /** The {@link ProvenanceLevel} this hint expects (inverse of {@link #fromLevel}). */
    public ProvenanceLevel expectedLevel() {
        return switch (this) {
            case EXPECT_DETAILED -> ProvenanceLevel.DETAILED;
            case EXPECT_SUMMARY -> ProvenanceLevel.SUMMARY;
            case EXPECT_NONE -> ProvenanceLevel.NONE;
        };
    }
}
