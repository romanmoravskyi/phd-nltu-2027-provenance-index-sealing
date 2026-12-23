package org.romanmoravskyi.phd.usecases.episodeseal;

import java.util.Locale;

/**
 * {@code episode.mode}: what the job does with a detailed-capture episode that has ended.
 *
 * <ul>
 *   <li>{@link #SEAL}: the method. Detailed documents go through the rollover alias; the {@code EpisodeSealer}
 *       rolls the index over, blocks writes and force-merges it once the episode has drained.</li>
 *   <li>{@link #NAMING}: detailed documents go to {@code provenance-detailed-ep-<episodeSeq>}; no closing step.</li>
 *   <li>{@link #OFF}: detailed documents go through the rollover alias; no closing step (the baselines with a
 *       polled index policy and with a count poller).</li>
 * </ul>
 *
 * <p>In every mode the router emits per-episode summaries and the sealer logs them and counts the store, so the
 * job graph is identical in all scenarios and the job counts documents in the same way.
 */
public enum EpisodeMode {
    SEAL, NAMING, OFF;

    public static EpisodeMode parse(String raw) {
        if (raw == null) {
            throw new IllegalArgumentException("episode.mode is required (seal | naming | off)");
        }
        try {
            return valueOf(raw.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Unknown episode.mode '" + raw + "' (expected seal | naming | off)");
        }
    }
}
