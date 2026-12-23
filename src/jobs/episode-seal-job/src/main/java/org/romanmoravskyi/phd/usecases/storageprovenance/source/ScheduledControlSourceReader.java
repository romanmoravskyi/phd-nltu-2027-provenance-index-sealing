package org.romanmoravskyi.phd.usecases.storageprovenance.source;

import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.util.Preconditions;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;
import org.romanmoravskyi.phd.usecases.storageprovenance.source.ScheduledControlSource.ScheduleEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Deterministic schedule-replay reader: FLIP-27 lifecycle, one {@link ScheduledExecutorService} thread,
 * {@link CompletableFuture} availability and a {@code provenanceLevelScore} gauge. It replays a fixed
 * {@link ProvenanceLevel} schedule from wall-clock offsets relative to the anchor ({@link #K_ANCHOR_MS}), or to
 * {@link #start()} if no anchor is set.
 *
 * <p>Behavior:
 * <ul>
 *   <li>The level in effect at elapsed time {@code t} is the level of the last schedule entry whose offset
 *       {@code <= t} (before the first offset: the first entry's level).</li>
 *   <li>Emits the current level on every poll: a heartbeat every {@code control.poll.ms} keeps the broadcast
 *       state fresh. The next wake is the <i>earlier</i> of the poll interval and the next scheduled transition,
 *       so a transition is emitted promptly whatever the poll interval (deterministic replay).</li>
 *   <li>After the last entry, the final level is held (heartbeated) indefinitely.</li>
 * </ul>
 *
 * <p>Experiments use this source so that transitions are identical across repetitions and scenarios.
 */
public class ScheduledControlSourceReader implements SourceReader<ProvenanceControlMessage, ScheduledControlSourceSplit> {

    private static final Logger LOG = LoggerFactory.getLogger(ScheduledControlSourceReader.class);

    public static final String K_POLL_MS = "control.poll.ms";
    /**
     * When &gt; 0, schedule offsets count from this wall-clock instant (epoch ms) instead of from reader start, so
     * a restart does not shift the schedule. Before the anchor the first entry's level is in effect.
     */
    public static final String K_ANCHOR_MS = "control.schedule.anchor.epoch.ms";

    private final long anchorMillis;

    private final long pollMs;
    private final List<ScheduleEntry> schedule; // non-empty, sorted ascending by offset (validated by the source)

    private volatile boolean running = true;
    // 'level' is volatile because the metric reporter thread reads it via the gauge below.
    private volatile ProvenanceLevel level;
    private long startMillis;

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "scheduled-control-scheduler");
                t.setDaemon(true);
                return t;
            });

    private volatile CompletableFuture<Void> availability = new CompletableFuture<>();

    public ScheduledControlSourceReader(ParameterTool p, List<ScheduleEntry> schedule, SourceReaderContext context) {
        this.pollMs = p != null ? p.getLong(K_POLL_MS) : 0L;
        this.anchorMillis = p != null ? p.getLong(K_ANCHOR_MS, 0L) : 0L;
        this.schedule = schedule;

        Preconditions.checkArgument(pollMs > 0, "control.poll.ms must be > 0");
        Preconditions.checkArgument(schedule != null && !schedule.isEmpty(), "control.schedule must be non-empty");

        this.level = schedule.get(0).level();

        // Export the active level as a Flink metric for Grafana/Prometheus and the experiment scripts.
        // Score: DETAILED=2, SUMMARY=1, NONE=0.
        if (context != null) {
            final Gauge<Integer> levelGauge = () -> levelScore(level);
            context.metricGroup().gauge("provenanceLevelScore", levelGauge);
        }

        LOG.info("Scheduled control policy: poll={}ms, schedule={}, anchor={}", pollMs, schedule,
                anchorMillis > 0 ? anchorMillis : "reader start");
    }

    private static int levelScore(ProvenanceLevel l) {
        return switch (l) {
            case DETAILED -> 2;
            case SUMMARY -> 1;
            case NONE -> 0;
        };
    }

    @Override
    public void start() {
        startMillis = anchorMillis > 0 ? anchorMillis : System.currentTimeMillis();
        // Make the reader immediately available, so the level in effect is emitted at once (deterministic start).
        if (!availability.isDone()) {
            availability.complete(null);
        }
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        return availability;
    }

    @Override
    public void close() {
        running = false;
        scheduler.shutdownNow();
        if (!availability.isDone()) {
            availability.complete(null);
        }
    }

    @Override
    public InputStatus pollNext(ReaderOutput<ProvenanceControlMessage> out) {
        if (!running) {
            return InputStatus.END_OF_INPUT;
        }

        long elapsed = System.currentTimeMillis() - startMillis;
        ProvenanceLevel current = levelAt(elapsed);

        if (current != level) {
            LOG.info("Scheduled control switch -> {} (elapsed {}s)", current, elapsed / 1000);
            level = current;
        } else {
            LOG.debug("Scheduled control heartbeat (stay {}) elapsed={}s", level, elapsed / 1000);
        }

        out.collect(new ProvenanceControlMessage(current));

        scheduleNext(elapsed);
        return InputStatus.NOTHING_AVAILABLE;
    }

    /** The scheduled level in effect at {@code elapsedMs} (schedule is sorted ascending by offset). */
    private ProvenanceLevel levelAt(long elapsedMs) {
        ProvenanceLevel current = schedule.get(0).level(); // baseline before the first offset
        for (ScheduleEntry entry : schedule) {
            if (entry.offsetMs() <= elapsedMs) {
                current = entry.level();
            } else {
                break;
            }
        }
        return current;
    }

    /** Wake at the earlier of the next heartbeat (poll interval) and the next scheduled transition. */
    private void scheduleNext(long elapsed) {
        if (!running || scheduler.isShutdown()) {
            return;
        }

        long delay = pollMs;
        for (ScheduleEntry entry : schedule) {
            if (entry.offsetMs() > elapsed) {
                delay = Math.min(delay, entry.offsetMs() - elapsed);
                break; // schedule is sorted; the first future entry is the nearest transition
            }
        }
        if (delay < 1L) {
            delay = 1L;
        }

        CompletableFuture<Void> next = new CompletableFuture<>();
        availability = next;

        try {
            scheduler.schedule(() -> next.complete(null), delay, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException ignore) {
            // shutdown raced; ensure the reader unblocks and exits
            next.complete(null);
        }
    }

    @Override
    public List<ScheduledControlSourceSplit> snapshotState(long checkpointId) {
        return Collections.emptyList();
    }

    @Override
    public void addSplits(List<ScheduledControlSourceSplit> splits) { }

    @Override
    public void notifyNoMoreSplits() { }
}
