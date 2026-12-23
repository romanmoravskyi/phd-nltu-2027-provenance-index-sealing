package org.romanmoravskyi.phd.usecases.storageprovenance.model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;

import java.io.Serializable;

/**
 * Plain-Java snapshot of the metadata joined onto a reading, computed once per metadata update in
 * {@code SensorReadingMetadataJoinFunction#processElement2}, never per reading. Held in the join operator's
 * {@code ValueState} and attached to every {@code EnrichedSensorReading} of that sensor, so a reading costs one
 * state read and no hashing (with the RocksDB state backend the state read deserializes a new copy).
 *
 * <p>Deliberately a flat Kryo-friendly POJO rather than the Avro {@code SensorMetadata} record: the enriched
 * tuple crosses the window {@code keyBy} shuffle, and carrying a plain POJO avoids dragging an Avro
 * {@code SpecificRecord} through Kryo on every reading. The two content hashes are precomputed here so nothing
 * downstream re-hashes:
 * <ul>
 *   <li>{@code metadataUid}: first 8 bytes (big-endian) of SHA-256 over the canonical Avro binary of the whole
 *       {@code SensorMetadata} record; used as the metadata parent UID in the graph.</li>
 *   <li>{@code metadataHashHex}: full 64-hex of that same digest; the metadata version identity.</li>
 *   <li>{@code sharedSubgraphId}: full 64-hex SHA-256 of the shared block (location block, firmware version and
 *       update time); the content-addressed shared-subgraph key.</li>
 * </ul>
 * The remaining fields carry the shared location-block content (and a few descriptive metadata fields) so the
 * router can build the content-addressed subgraph document without re-reading Kafka.
 */
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class JoinedMetadata implements Serializable {

    private long metadataUid;
    private String metadataHashHex;
    private String sharedSubgraphId;

    private String sensorType;
    private String manufacturer;
    private String firmwareVersion;
    private long updatedAt;

    private String locationId;
    private String locationName;
    private String region;
    private String facilityType;
    private String geohash;
}
