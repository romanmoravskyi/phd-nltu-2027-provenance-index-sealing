package org.romanmoravskyi.phd.usecases.storageprovenance.function;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Storage-lifecycle coordinator. A parallelism-1 {@link ProcessFunction} wired as a second consumer of the same
 * control-source stream that feeds the broadcast plane, so it sees the identical
 * {@link ProvenanceControlMessage} sequence and reacts to <b>level transitions</b> with OpenSearch index
 * actions (via {@link OpenSearchAdminClient}). It emits nothing ({@code OUT = Void}); a discarding sink closes
 * the branch.
 *
 * <p><b>Transitions.</b> The first message is the baseline, not a transition. After it, a change of the level
 * triggers the actions of this table. All other messages act only through the re-assertion described below it:
 * <table>
 *   <caption>transition &rarr; REST actions</caption>
 *   <tr><th>Transition</th><th>Actions</th><th>Rationale</th></tr>
 *   <tr><td><b>DEMOTE out of DETAILED</b> (DETAILED&rarr;SUMMARY or DETAILED&rarr;NONE)</td>
 *       <td>none, the demote is only logged</td>
 *       <td>{@code EpisodeSealer} closes the index once the episode has drained; acting on the level change
 *           itself would be too early, because documents of the episode are still in the windows.</td></tr>
 *   <tr><td><b>PROMOTE into DETAILED</b> (…&rarr;DETAILED)</td>
 *       <td>resolve the alias's current write index &rarr;
 *           {@code PUT /<write-index>/_settings {"index.refresh_interval":"30s"}}</td>
 *       <td>Absorb the incoming burst with cheaper refreshes. Targeted at the write index only: a settings PUT
 *           through the alias fans out to sealed (soon read_only) generations.</td></tr>
 *   <tr><td>SUMMARY&harr;NONE</td><td>none</td><td>No hot detailed generation is involved.</td></tr>
 * </table>
 *
 * <p><b>The relax is an invariant, not a one-shot.</b> The promote above resolves the write index <i>once</i>.
 * The detailed alias can roll over <i>while the level is DETAILED</i>: {@code EpisodeSealer} rolls it over when it
 * closes the previous episode, the index policy does so by size (in the polled baseline also by age), and the count
 * baseline does so from a script. The new generation comes up at the {@code provenance-detailed} template's
 * {@code 1s}, silently reverting the relax part-way through the promoted period. So while the level is DETAILED the
 * coordinator re-resolves the write index on the control heartbeat (at
 * most once per {@code storage.coordinator.refresh.recheck.interval.ms}, default 30000) and re-applies the relax
 * whenever the resolved index differs from the one it last relaxed. The same path covers a job that
 * <i>starts</i> at DETAILED, where the baseline message is not a transition and the promote branch therefore
 * never runs, and it heals a promote that the rate limiter suppressed. It is deliberately independent of the
 * rate limiter: it asserts a declared steady state on one index.
 *
 * <p>The re-assertion is gated by the same {@code storage.coordinator.refresh.relax.enabled} flag as the promote
 * relax. When it runs it increments {@code refreshRelaxActions} like any other refresh PUT, because the counter
 * counts refresh actions taken.
 *
 * <p><b>Rate limiting.</b> No two action batches fire closer than
 * {@code storage.coordinator.min.action.interval.ms} (default 60000). A promote whose batch is suppressed
 * increments {@code suppressedActions} and is logged. Transitions without a batch are neither rate-limited nor
 * counted.
 *
 * <p><b>Switches.</b> With {@code storage.coordinator.enabled=false} (the log line says "T1", a label of an
 * earlier experiment) the operator stays in the topology, so the job graph is identical, but it performs no HTTP
 * action. All five counters are registered regardless, so the set of metrics is the same. With
 * {@code storage.coordinator.refresh.relax.enabled=false} (default {@code true}; the log line says "T3", also an
 * earlier label) the refresh interval is never changed and stays at the {@code 1s} the index template sets; the
 * index policy alone cannot change a refresh interval on a level change. With the
 * relax off, {@code refreshRelaxActions} must stay <b>0</b>.
 *
 * <p><b>Hint, never correctness.</b> Every HTTP call is log-and-continue (see {@link OpenSearchAdminClient}); a
 * failure increments {@code actionFailures} and the job proceeds.
 */
public class StorageLifecycleCoordinator extends ProcessFunction<ProvenanceControlMessage, Void> {

    private static final Logger LOG = LoggerFactory.getLogger(StorageLifecycleCoordinator.class);

    private static final long ADMIN_TIMEOUT_MS = 2000L;
    private static final String RESTORED_REFRESH_INTERVAL = "1s";
    private static final String RELAXED_REFRESH_INTERVAL = "30s";
    private static final int FORCE_MERGE_SEGMENTS = 1;

    // Config (serialized with the function; primitives/Strings only).
    private final boolean enabled;
    private final boolean refreshRelaxEnabled;
    private final long minActionIntervalMs;
    private final long relaxRecheckIntervalMs;
    private final String detailedAlias;
    private final String osHost;
    private final int osPort;

    // Runtime state (transient; created in open()).
    private transient OpenSearchAdminClient client;
    private transient Counter rolloverActions;
    private transient Counter forceMergeActions;
    private transient Counter refreshRelaxActions;
    private transient Counter actionFailures;
    private transient Counter suppressedActions;

    // Transition tracking: null until the baseline (first) message is seen.
    private ProvenanceLevel lastLevel = null;
    // Timestamp (epoch ms) of the last action batch; 0 = none yet (never rate-limits the first batch).
    private long lastActionBatchMillis = 0L;
    // The write index this coordinator last successfully relaxed; null = the relax is not asserted anywhere.
    private String relaxedWriteIndex = null;
    // Timestamp (epoch ms) of the last write-index re-resolve; 0 = none yet (never delays the first check).
    private long lastRelaxCheckMillis = 0L;

    public StorageLifecycleCoordinator(ParameterTool parameters) {
        this.enabled = parameters.getBoolean("storage.coordinator.enabled", true);
        this.refreshRelaxEnabled = parameters.getBoolean("storage.coordinator.refresh.relax.enabled", true);
        this.minActionIntervalMs = parameters.getLong("storage.coordinator.min.action.interval.ms", 60_000L);
        this.relaxRecheckIntervalMs =
                parameters.getLong("storage.coordinator.refresh.recheck.interval.ms", 30_000L);
        this.detailedAlias = parameters.get("sink.opensearch.provenance.detailed.alias", "provenance-detailed-write");
        this.osHost = parameters.get("sink.opensearch.hostname", "localhost");
        this.osPort = parameters.getInt("sink.opensearch.port", 9200);
    }

    @Override
    public void open(Configuration parameters) {
        client = new OpenSearchAdminClient(osHost, osPort, Duration.ofMillis(ADMIN_TIMEOUT_MS));

        MetricGroup metricGroup = getRuntimeContext().getMetricGroup();
        rolloverActions = metricGroup.counter("rolloverActions");
        forceMergeActions = metricGroup.counter("forceMergeActions");
        refreshRelaxActions = metricGroup.counter("refreshRelaxActions");
        actionFailures = metricGroup.counter("actionFailures");
        suppressedActions = metricGroup.counter("suppressedActions");

        LOG.info("StorageLifecycleCoordinator open: enabled={}, refreshRelaxEnabled={}, minActionInterval={}ms, relaxRecheckInterval={}ms, detailedAlias='{}', opensearch={}:{}",
                enabled, refreshRelaxEnabled, minActionIntervalMs, relaxRecheckIntervalMs, detailedAlias, osHost, osPort);
    }

    @Override
    public void processElement(ProvenanceControlMessage message, Context ctx, Collector<Void> out) {
        ProvenanceLevel newLevel = message.getProvenanceMode();
        if (newLevel == null) {
            return; // defensive: never act on a malformed control message
        }

        if (lastLevel == null) {
            // Baseline: the first message establishes the starting level; no transition action. A baseline of
            // DETAILED still needs the relax asserted, which the re-assertion path below does on this and every
            // subsequent heartbeat.
            lastLevel = newLevel;
            LOG.info("Coordinator baseline level = {}", newLevel);
            reassertRelaxIfWriteIndexChanged();
            return;
        }

        if (newLevel == lastLevel) {
            // Heartbeat, not a transition. The one thing that can drift between transitions is the write index
            // behind the detailed alias (the sealer, the index policy or the count script can roll it over), so
            // re-check it here.
            reassertRelaxIfWriteIndexChanged();
            return;
        }

        ProvenanceLevel previous = lastLevel;
        lastLevel = newLevel;
        onTransition(previous, newLevel);
    }

    private void onTransition(ProvenanceLevel previous, ProvenanceLevel next) {
        boolean demoteOutOfDetailed = previous == ProvenanceLevel.DETAILED && next != ProvenanceLevel.DETAILED;
        boolean promoteIntoDetailed = next == ProvenanceLevel.DETAILED;

        if (demoteOutOfDetailed) {
            // Detailed provenance stops flowing, so whatever generation was relaxed is no longer the relax
            // target: it is about to stop receiving writes. Clearing here also stops a later promote from
            // mistaking a stale name for an already-asserted relax.
            relaxedWriteIndex = null;
        }

        if (demoteOutOfDetailed) {
            // No storage action on a demote: the EpisodeSealer closes the index once the episode has drained,
            // and this operator only relaxes the refresh interval while the level is DETAILED.
            LOG.info("Coordinator DEMOTE {} -> {}: demote path off in the episode-seal build, no storage action",
                    previous, next);
            return;
        }

        if (!promoteIntoDetailed) {
            // SUMMARY <-> NONE: no hot detailed generation to seal or relax.
            LOG.info("Coordinator: transition {} -> {} needs no storage action", previous, next);
            return;
        }

        if (!enabled) {
            // Coordinator switched off: the operator stays in the graph but takes no action.
            LOG.info("Coordinator DISABLED (T1): observed {} transition {} -> {}, no storage action",
                    demoteOutOfDetailed ? "DEMOTE" : "PROMOTE", previous, next);
            return;
        }

        if (promoteIntoDetailed && !refreshRelaxEnabled) {
            // The relax is the promote path's only action, so with it off there is nothing to do.
            // Return before the rate limiter, deliberately: an empty batch must neither stamp
            // lastActionBatchMillis nor count as suppressed.
            LOG.info("Coordinator PROMOTE {} -> {}: refresh relax disabled (T3), no storage action", previous, next);
            return;
        }

        long now = System.currentTimeMillis();
        long sinceLast = now - lastActionBatchMillis;
        if (lastActionBatchMillis != 0L && sinceLast < minActionIntervalMs) {
            suppressedActions.inc();
            LOG.info("Coordinator rate-limited: {} transition {} -> {} suppressed ({} ms since last batch < {} ms)",
                    demoteOutOfDetailed ? "DEMOTE" : "PROMOTE", previous, next, sinceLast, minActionIntervalMs);
            return;
        }
        lastActionBatchMillis = now;

        promote(previous, next);
    }

    /**
     * PROMOTE into DETAILED: relax the current hot write index's refresh interval to
     * {@value #RELAXED_REFRESH_INTERVAL} to absorb the burst cheaply.
     *
     * <p>The write index is resolved first because a settings PUT through the alias fans out to every generation
     * behind it, sealed ones included, which the index policy later marks read_only (the PUT would fail there, and
     * a sealed generation could be left at the relaxed interval). If the write index cannot be resolved, the relax
     * is skipped entirely rather than falling back to a PUT through the alias.
     *
     * <p>The relaxed index name is remembered so {@link #reassertRelaxIfWriteIndexChanged()} can detect a rollover
     * that happens later in the same DETAILED period and re-apply the relax to the new generation.
     */
    private void promote(ProvenanceLevel previous, ProvenanceLevel next) {
        long t0 = System.currentTimeMillis();
        lastRelaxCheckMillis = t0; // this resolve counts as the first write-index check of this DETAILED period
        String writeIndex = client.resolveWriteIndex(detailedAlias);
        if (writeIndex == null) {
            actionFailures.inc();
            LOG.warn("Coordinator PROMOTE {} -> {}: could not resolve write index of '{}'; skipping refresh relax",
                    previous, next, detailedAlias);
            return;
        }
        if (client.putRefreshInterval(writeIndex, RELAXED_REFRESH_INTERVAL)) {
            refreshRelaxActions.inc();
            relaxedWriteIndex = writeIndex;
            LOG.info("Coordinator PROMOTE {} -> {}: relaxed refresh_interval={} on hot write index '{}' ({} ms)",
                    previous, next, RELAXED_REFRESH_INTERVAL, writeIndex, System.currentTimeMillis() - t0);
        } else {
            actionFailures.inc();
            LOG.warn("Coordinator PROMOTE {} -> {}: relax refresh_interval on '{}' failed", previous, next, writeIndex);
        }
    }

    /**
     * Keep {@value #RELAXED_REFRESH_INTERVAL} asserted on whatever index the detailed alias currently writes to,
     * for as long as the level is DETAILED. Called on the baseline message and on every control heartbeat (see the
     * class Javadoc): the alias can roll over while the level is DETAILED, and the fresh generation comes up at the
     * template's {@code 1s}, so a promote-time relax alone lasts only until the next rollover.
     *
     * <p>Cheap by construction: at most one {@code GET /_alias/<alias>} per
     * {@code storage.coordinator.refresh.recheck.interval.ms}, and a settings PUT only when the resolved index
     * actually differs from {@link #relaxedWriteIndex}. In the steady state (no rollover) it is one small GET
     * every 30 s and nothing else.
     *
     * <p>Gated on {@link #refreshRelaxEnabled}, so with the relax off no refresh PUT is issued from here either.
     */
    private void reassertRelaxIfWriteIndexChanged() {
        if (!enabled || !refreshRelaxEnabled) {
            return; // Coordinator off: no actions at all. Relax off: no refresh action on any path.
        }
        if (lastLevel != ProvenanceLevel.DETAILED) {
            return; // nothing is writing detailed provenance, so there is no hot generation to relax
        }

        long now = System.currentTimeMillis();
        if (lastRelaxCheckMillis != 0L && now - lastRelaxCheckMillis < relaxRecheckIntervalMs) {
            return;
        }
        lastRelaxCheckMillis = now;

        String writeIndex = client.resolveWriteIndex(detailedAlias);
        if (writeIndex == null) {
            actionFailures.inc();
            LOG.warn("Coordinator RELAX RE-ASSERT: could not resolve write index of '{}'; relax left unasserted",
                    detailedAlias);
            return;
        }
        if (writeIndex.equals(relaxedWriteIndex)) {
            return; // same generation we already relaxed; nothing drifted
        }

        String previousIndex = relaxedWriteIndex == null ? "(none)" : relaxedWriteIndex;
        long t0 = System.currentTimeMillis();
        if (client.putRefreshInterval(writeIndex, RELAXED_REFRESH_INTERVAL)) {
            refreshRelaxActions.inc();
            relaxedWriteIndex = writeIndex;
            LOG.info("Coordinator RELAX RE-ASSERT: write index of '{}' moved {} -> '{}' while DETAILED; relaxed refresh_interval={} ({} ms)",
                    detailedAlias, previousIndex, writeIndex, RELAXED_REFRESH_INTERVAL,
                    System.currentTimeMillis() - t0);
        } else {
            actionFailures.inc();
            LOG.warn("Coordinator RELAX RE-ASSERT: relax refresh_interval on '{}' failed (was '{}')",
                    writeIndex, previousIndex);
        }
    }
}
