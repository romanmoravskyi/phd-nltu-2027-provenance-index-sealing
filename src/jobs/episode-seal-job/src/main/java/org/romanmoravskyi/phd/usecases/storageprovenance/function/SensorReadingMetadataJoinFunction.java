package org.romanmoravskyi.phd.usecases.storageprovenance.function;

import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecord;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.provenance.tuple.UrdTupleType;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.SensorReading;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.EnrichedSensorReading;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphTupleKind;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphUrdData;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.JoinedMetadata;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.LocationBlock;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.ProvenanceGraphMeta;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.SensorMetadata;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;

/**
 * Stream&ndash;stream join of the high-rate readings against the slowly-changing sensor-metadata dimension.
 * This is not a window join: {@code ValueState} keeps the latest metadata snapshot per {@code sensorId}; readings
 * enrich against whatever is currently there.
 *
 * <p>Cost discipline on the hot path: SHA-256 is computed once per metadata update in
 * {@link #processElement2} over the canonical Avro binary encodings (stable field order), never per reading.
 * Two hashes are derived and stored on the {@link JoinedMetadata} snapshot:
 * <ul>
 *   <li>metadata content hash &rarr; first 8 bytes (big-endian) become the numeric metadata parent UID;
 *       full 64-hex is the metadata version identity;</li>
 *   <li><b>shared-block</b> content hash &rarr; full 64-hex is the {@code sharedSubgraphId} (the
 *       content-addressed shared-subgraph key that dedup uses). See {@link #sharedBlockBytes} for exactly
 *       what it covers, and why that is not simply the {@code locationBlock}.</li>
 * </ul>
 *
 * <p><b>Hash scope.</b> The hash must cover every field the stored shared block carries, or the dedup path
 * returns a subgraph document stuck at its first-miss values after a metadata update and reconstruction is
 * silently lossy. The fix is deliberately <b>not</b> "hash all of it":
 * <ul>
 *   <li>{@code firmwareVersion} and {@code updatedAt} are <b>in</b> the hash. They are genuinely shared (the
 *       load driver updates a subset of sensors to a common firmware string and a common timestamp), so a
 *       location's block splits into one shared subgraph per metadata version.</li>
 *   <li>{@code metadataUid} is <b>out</b> of the hash <i>and out of the shared block entirely</i>. It is the
 *       digest of the whole {@link SensorMetadata} record, which includes {@code sensorId}, so it is unique
 *       per sensor: hashing it would give every sensor its own private "shared" subgraph, driving the hit
 *       ratio to zero and making the dedup path strictly worse than flat. It is not lost: it is already a
 *       parent edge on every joined node ({@code parentRefs}), which is where a per-sensor identity belongs.</li>
 * </ul>
 * Keeping {@code updatedAt} in the hash is safe only because the load driver stamps one timestamp per update
 * batch rather than per message; a source that re-stamped every metadata emission would churn the hash and
 * destroy sharing. That is a property of the workload.
 *
 * <p>Never buffer readings: if no metadata has arrived, emit immediately with {@code metadataPending=true}
 * (parents = [readingUid], fanIn = 1, no shared subgraph) so the business path never stalls. With metadata:
 * parents = [readingUid, metadataUid], {@code kind = JOIN}, {@code fanIn = 2}.
 *
 * <p>The join node's own {@code uid} is deliberately not {@code readingUid}: {@code readingUid} names the
 * upstream raw-reading node (depth 0) and is always one of this node's parents, so reusing it as this node's
 * own identity would make the node its own parent. {@link #joinNodeUid} derives a distinct id.
 */
public class SensorReadingMetadataJoinFunction
        extends KeyedCoProcessFunction<String, SensorReading, SensorMetadata, EnrichedSensorReading> {

    private transient ValueState<JoinedMetadata> metadataState;
    private transient MessageDigest digest;

    @Override
    public void open(Configuration parameters) throws NoSuchAlgorithmException {
        metadataState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("latestMetadata", JoinedMetadata.class));
        digest = MessageDigest.getInstance("SHA-256");
    }

    @Override
    public void processElement1(SensorReading reading, Context ctx, Collector<EnrichedSensorReading> out) throws Exception {
        long readingUid = readingUid(reading);
        JoinedMetadata metadata = metadataState.value();

        EnrichedSensorReading enriched = new EnrichedSensorReading(
                reading.getKey(),
                reading.getTimestamp(),
                reading.getStimulus(),
                reading.getValue(),
                reading.getProvenanceLevel());

        GraphUrdData graph = new GraphUrdData();
        graph.init(UrdTupleType.JOIN);
        graph.setUid(joinNodeUid(readingUid));
        graph.setKind(GraphTupleKind.JOIN);

        List<Long> parents = new ArrayList<>(2);
        parents.add(readingUid);

        if (metadata == null) {
            // No metadata yet: emit a placeholder immediately (never stall the business path).
            enriched.setMetadataPending(true);
            graph.setGraphMetadata(new ProvenanceGraphMeta(null, 1, 1));
        } else {
            enriched.setMetadataPending(false);
            enriched.setJoinedMetadata(metadata);
            parents.add(metadata.getMetadataUid());
            graph.setGraphMetadata(new ProvenanceGraphMeta(metadata.getSharedSubgraphId(), 1, 2));
        }

        graph.setParentRefs(parents);
        enriched.setUrdData(graph);
        out.collect(enriched);
    }

    @Override
    public void processElement2(SensorMetadata metadata, Context ctx, Collector<EnrichedSensorReading> out) throws Exception {
        // Slowly-changing dimension: update state only. Compute both content hashes exactly once here.
        LocationBlock locationBlock = metadata.getLocationBlock();

        byte[] metadataDigest = sha256(avroBinary(metadata));
        byte[] sharedBlockDigest = sha256(sharedBlockBytes(
                locationBlock, metadata.getFirmwareVersion(), metadata.getUpdatedAt()));

        long metadataUid = ByteBuffer.wrap(metadataDigest, 0, Long.BYTES).getLong(); // big-endian
        String metadataHashHex = toHex(metadataDigest);
        String sharedSubgraphId = toHex(sharedBlockDigest);

        JoinedMetadata snapshot = new JoinedMetadata(
                metadataUid,
                metadataHashHex,
                sharedSubgraphId,
                metadata.getSensorType(),
                metadata.getManufacturer(),
                metadata.getFirmwareVersion(),
                metadata.getUpdatedAt(),
                locationBlock.getLocationId(),
                locationBlock.getLocationName(),
                locationBlock.getRegion(),
                locationBlock.getFacilityType(),
                locationBlock.getGeohash());

        metadataState.update(snapshot);
    }

    /**
     * Cheap, deterministic node identity for a reading (not cryptographic: reading UIDs are just DAG
     * node ids, and this runs for every reading, up to 15k rec/s, where SHA-256 would be far too expensive).
     */
    private static long readingUid(SensorReading reading) {
        long h = 1125899906842597L;
        h = 31 * h + (reading.getKey() == null ? 0 : reading.getKey().hashCode());
        h = 31 * h + reading.getTimestamp();
        h = 31 * h + Double.doubleToLongBits(reading.getValue());
        return h;
    }

    /**
     * Distinct node identity for the join output, derived from (but never equal to) {@code readingUid};
     * see the class Javadoc on why the join node cannot reuse its own parent's id.
     */
    private static long joinNodeUid(long readingUid) {
        return readingUid ^ 0x9E3779B97F4A7C15L; // golden-ratio mix, cheap and collision-safe in practice
    }

    private byte[] sha256(byte[] input) {
        digest.reset();
        return digest.digest(input);
    }

    /**
     * Canonical byte encoding of the <b>shared</b> block: the exact content the {@code sharedSubgraphId}
     * addresses, and therefore the exact content a dedup hit asserts has not changed. Must cover every field the
     * stored subgraph document carries, or the dedup path goes lossy (see the class Javadoc).
     *
     * <p>Layout: the {@code locationBlock}'s canonical Avro binary, then a 4-byte big-endian length prefix and the
     * UTF-8 {@code firmwareVersion}, then the 8-byte big-endian {@code updatedAt}. The length prefix is what makes
     * the encoding injective: without it {@code ("fw-1.0", 10)} and {@code ("fw-1.0" + "  …")} could collide across
     * the field boundary. Avro's own encoding is already length-prefixed and field-ordered, so the concatenation
     * as a whole is unambiguous.
     *
     * <p>Called once per metadata update, never on the reading hot path.
     */
    private static byte[] sharedBlockBytes(LocationBlock block, String firmwareVersion, Long updatedAt)
            throws IOException {
        byte[] blockBytes = avroBinary(block);
        byte[] firmware = firmwareVersion == null
                ? new byte[0]
                : firmwareVersion.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(blockBytes.length + Integer.BYTES + firmware.length + Long.BYTES)
                .put(blockBytes)
                .putInt(firmware.length)
                .put(firmware)
                .putLong(updatedAt == null ? 0L : updatedAt)
                .array();
    }

    private static byte[] avroBinary(SpecificRecord record) throws IOException {
        SpecificDatumWriter<SpecificRecord> writer = new SpecificDatumWriter<>(record.getSchema());
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        writer.write(record, encoder);
        encoder.flush();
        return out.toByteArray();
    }

    private static String toHex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }
}
