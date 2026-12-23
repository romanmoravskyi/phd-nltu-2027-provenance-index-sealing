package org.romanmoravskyi.phd.usecases.episodeseal.model;

import java.io.Serializable;

/**
 * One router subtask's account of one ended episode: emitted by {@code EpisodeRouterOperator} at the end of the
 * window that was open when the drain signal arrived (after a restore: the window open at the restore), after every
 * window of that subtask has fired. Also carries the router's in-job assertion failure
 * ({@code type = "assert-fail"}).
 *
 * <p>Flink POJO (public no-arg constructor, public fields).
 */
public class EpisodeSummary implements Serializable {

    public static final String TYPE_SUMMARY = "summary";
    public static final String TYPE_ASSERT_FAIL = "assert-fail";

    public String type;
    public int episodeSeq;
    public int subtask;
    public int numSubtasks;
    /** Detailed documents this subtask emitted to the sink for this episode. */
    public long docsEmitted;
    /** The window end (epoch ms) at which the subtask released the episode. */
    public long windowEnd;
    /** Wall clock (epoch ms) when the summary was emitted. */
    public long emittedAt;
    public String detail;

    public EpisodeSummary() {
    }

    public static EpisodeSummary summary(int episodeSeq, int subtask, int numSubtasks, long docsEmitted,
                                         long windowEnd, long emittedAt) {
        EpisodeSummary s = new EpisodeSummary();
        s.type = TYPE_SUMMARY;
        s.episodeSeq = episodeSeq;
        s.subtask = subtask;
        s.numSubtasks = numSubtasks;
        s.docsEmitted = docsEmitted;
        s.windowEnd = windowEnd;
        s.emittedAt = emittedAt;
        return s;
    }

    public static EpisodeSummary assertFail(int episodeSeq, int subtask, int numSubtasks, String detail, long now) {
        EpisodeSummary s = new EpisodeSummary();
        s.type = TYPE_ASSERT_FAIL;
        s.episodeSeq = episodeSeq;
        s.subtask = subtask;
        s.numSubtasks = numSubtasks;
        s.detail = detail;
        s.emittedAt = now;
        return s;
    }

    @Override
    public String toString() {
        return "EpisodeSummary{" + type + ", ep=" + episodeSeq + ", subtask=" + subtask + "/" + numSubtasks
                + ", docs=" + docsEmitted + ", windowEnd=" + windowEnd + (detail != null ? ", " + detail : "") + "}";
    }
}
