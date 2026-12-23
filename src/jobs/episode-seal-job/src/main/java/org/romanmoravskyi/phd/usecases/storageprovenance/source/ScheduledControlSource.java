package org.romanmoravskyi.phd.usecases.storageprovenance.source;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;

/**
 * Control source that replays a <b>deterministic schedule</b> of level transitions from config, so experiments
 * do not depend on a controller. A parallelism-1, unbounded FLIP-27 source that emits
 * {@link ProvenanceControlMessage}. Selected via {@code control.source.type=scheduled}.
 *
 * <p>Schedule format ({@code control.schedule}): comma-separated {@code <offset>:<LEVEL>} entries, where the
 * offset is measured from the wall-clock instant {@code control.schedule.anchor.epoch.ms}, or from source start if
 * that key is not set (all published runs set it), and carries a {@code s} (seconds) or {@code m} (minutes) suffix
 * (a bare number is read as seconds), and the level is {@code DETAILED|SUMMARY|NONE}. Example:
 * {@code 0s:DETAILED,600s:SUMMARY,900s:DETAILED,1500s:NONE} (also expressible as
 * {@code 0s:DETAILED,10m:SUMMARY,15m:DETAILED,25m:NONE}). The schedule is parsed and validated at construction
 * (on the client, so a malformed schedule fails job submission with a clear message) and shipped to the reader.
 */
public class ScheduledControlSource implements Source<ProvenanceControlMessage, ScheduledControlSourceSplit, Void> {

    public static final String K_SCHEDULE = "control.schedule";

    private final ParameterTool parameters;
    private final List<ScheduleEntry> schedule; // parsed + validated at construction, sorted ascending by offset

    public ScheduledControlSource(ParameterTool parameters) {
        this.parameters = parameters;
        String raw = parameters != null ? parameters.get(K_SCHEDULE, null) : null;
        this.schedule = parseSchedule(raw);
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.CONTINUOUS_UNBOUNDED;
    }

    @Override
    public SourceReader<ProvenanceControlMessage, ScheduledControlSourceSplit> createReader(SourceReaderContext readerContext) {
        return new ScheduledControlSourceReader(parameters, schedule, readerContext);
    }

    @Override
    public SplitEnumerator<ScheduledControlSourceSplit, Void> createEnumerator(SplitEnumeratorContext<ScheduledControlSourceSplit> enumContext) {
        return new ScheduledControlSourceSplitEnumerator(enumContext);
    }

    @Override
    public SplitEnumerator<ScheduledControlSourceSplit, Void> restoreEnumerator(SplitEnumeratorContext<ScheduledControlSourceSplit> enumContext, Void checkpoint) {
        return new ScheduledControlSourceSplitEnumerator(enumContext);
    }

    @Override
    public SimpleVersionedSerializer<ScheduledControlSourceSplit> getSplitSerializer() {
        return new SimpleVersionedSerializer<>() {
            @Override
            public int getVersion() {
                return 1;
            }

            @Override
            public byte[] serialize(ScheduledControlSourceSplit split) {
                return split.splitId().getBytes(StandardCharsets.UTF_8);
            }

            @Override
            public ScheduledControlSourceSplit deserialize(int version, byte[] serialized) {
                return new ScheduledControlSourceSplit(new String(serialized, StandardCharsets.UTF_8));
            }
        };
    }

    @Override
    public SimpleVersionedSerializer<Void> getEnumeratorCheckpointSerializer() {
        return new SimpleVersionedSerializer<>() {
            @Override
            public int getVersion() {
                return 1;
            }

            @Override
            public byte[] serialize(Void checkpoint) {
                return new byte[0];
            }

            @Override
            public Void deserialize(int version, byte[] serialized) {
                return null;
            }
        };
    }

    // --- schedule parsing (static + package-visible so it can be unit-tested) ---------------------------------

    /**
     * Parse and validate {@code control.schedule}. Fails fast (clear {@link IllegalArgumentException}) on a
     * missing/empty schedule or any malformed entry. Returns entries sorted ascending by offset.
     */
    static List<ScheduleEntry> parseSchedule(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException(
                    "control.schedule is required for control.source.type=scheduled "
                            + "(e.g. '0s:DETAILED,600s:SUMMARY,900s:DETAILED,1500s:NONE')");
        }

        List<ScheduleEntry> entries = new ArrayList<>();
        for (String token : raw.split(",")) {
            String trimmed = token.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            int colon = trimmed.indexOf(':');
            if (colon < 0) {
                throw new IllegalArgumentException(
                        "Malformed control.schedule entry '" + trimmed
                                + "' (expected '<offset>[s|m]:<LEVEL>', e.g. '600s:SUMMARY')");
            }
            long offsetMs = parseOffsetMs(trimmed.substring(0, colon).trim(), trimmed);
            ProvenanceLevel level = parseLevel(trimmed.substring(colon + 1).trim(), trimmed);
            entries.add(new ScheduleEntry(offsetMs, level));
        }

        if (entries.isEmpty()) {
            throw new IllegalArgumentException("control.schedule parsed to no entries: '" + raw + "'");
        }
        entries.sort(Comparator.comparingLong(ScheduleEntry::offsetMs));
        return entries;
    }

    private static long parseOffsetMs(String offsetPart, String token) {
        if (offsetPart.isEmpty()) {
            throw new IllegalArgumentException("Missing offset in control.schedule entry '" + token + "'");
        }

        char unit = offsetPart.charAt(offsetPart.length() - 1);
        long multiplier;
        String numberPart;
        if (unit == 's' || unit == 'S') {
            multiplier = 1_000L;
            numberPart = offsetPart.substring(0, offsetPart.length() - 1);
        } else if (unit == 'm' || unit == 'M') {
            multiplier = 60_000L;
            numberPart = offsetPart.substring(0, offsetPart.length() - 1);
        } else if (Character.isDigit(unit)) {
            multiplier = 1_000L; // bare number => seconds
            numberPart = offsetPart;
        } else {
            throw new IllegalArgumentException(
                    "Unknown time unit in offset '" + offsetPart + "' of entry '" + token + "' (use 's' or 'm')");
        }

        long value;
        try {
            value = Long.parseLong(numberPart.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Non-numeric offset '" + offsetPart + "' in entry '" + token + "'");
        }
        if (value < 0) {
            throw new IllegalArgumentException("Negative offset '" + offsetPart + "' in entry '" + token + "'");
        }
        return value * multiplier;
    }

    private static ProvenanceLevel parseLevel(String levelPart, String token) {
        if (levelPart.isEmpty()) {
            throw new IllegalArgumentException("Missing level in control.schedule entry '" + token + "'");
        }
        try {
            return ProvenanceLevel.valueOf(levelPart.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "Unknown provenance level '" + levelPart + "' in entry '" + token
                            + "' (expected DETAILED|SUMMARY|NONE)");
        }
    }

    /** One schedule step: emit {@code level} from {@code offsetMs} (relative to the anchor or source start) onward. */
    public record ScheduleEntry(long offsetMs, ProvenanceLevel level) implements Serializable {
    }
}
