package org.romanmoravskyi.phd.usecases.episodeseal.store;

import java.io.Serializable;
import java.util.Map;

/**
 * The store operations the {@code EpisodeSealer} needs. Unlike {@code OpenSearchAdminClient}, which logs and
 * continues, every method except {@link #log} throws on failure (a force-merge that outlasts the client timeout does
 * not count as one): a failed seal step fails the task, the job restores and the sealer replays the step, so the
 * sealer never gives up and never blocks an index it has not counted.
 */
public interface EpisodeStore extends Serializable {

    /** Called once on the task before first use. */
    default void open() {
    }

    /** Refresh every index the count covers. */
    void refresh() throws Exception;

    /** Detailed document count grouped by index and by {@code episodeSeq}: index -> (episodeSeq -> count). */
    Map<String, Map<Integer, Long>> countByIndexAndEpisode() throws Exception;

    /** The index the rollover alias currently writes to, or {@code null} if it has none. */
    String writeIndex() throws Exception;

    /** Unconditional rollover of the alias; returns the index that was the write index before. */
    String rollover() throws Exception;

    /** Set {@code index.blocks.write=true}. */
    void blockWrites(String index) throws Exception;

    /** Force-merge to one segment and wait for it (or for the client timeout, which is logged). */
    void forceMergeToOneSegment(String index) throws Exception;

    /** Best-effort write of one log document into the seal log index (never throws). */
    void log(String id, Map<String, Object> document);
}
