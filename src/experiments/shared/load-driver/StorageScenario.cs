using System.Diagnostics;
using Confluent.Kafka;
using org.romanmoravskyi.phd.avro.input;
using org.romanmoravskyi.phd.avro.metadata;
using PhD.Flink.Test.Common;
using PhD.Flink.Test.Common.Serialization;

// StorageScenario: workload generator of the "storage" scenario.
//
// Runs two Kafka producer loops concurrently for the same run:
//   1. Readings -> input.raw-sensor-reading: the loop of Scenarios.SteadyConstantRate (Program.cs) with the same
//      tick pacing, anomaly onset and share, and Local_QueueFull drop accounting, plus the "sustained" mode.
//   2. Metadata -> input.sensor-metadata: one SensorMetadata per sensor at startup, then periodic updates
//      to a subset, so the job's join, dedup and tiering have something to enrich against and dedup.
//
// Sharing degree: sensors are grouped into --locations contiguous blocks of (sensors / locations) sensors
// each, and locations are grouped into regions of --locations-per-region locations each. Every sensor belonging
// to one location carries a byte-identical LocationBlock (every field is a pure function of the run id and
// locationIndex/regionIndex, never of the sensor). That shared block, together with the firmware version and the
// update time, is what the job's router dedups. Sweep --locations 10/100/1000 at --sensors 5000 for
// high/medium/low sharing.
internal static class StorageScenario
{
    private const string MetadataTopic = "input.sensor-metadata";

    private static readonly string[] SensorTypes = { "temperature", "humidity", "pressure", "vibration", "flow" };
    private static readonly string[] Manufacturers = { "Acme", "Globex", "Initech", "Umbrella", "Soylent" };
    private static readonly string[] FacilityTypes = { "warehouse", "factory", "office", "substation", "depot" };

    private static readonly Dictionary<string, string> UnitBySensorType = new()
    {
        ["temperature"] = "C",
        ["humidity"] = "%RH",
        ["pressure"] = "kPa",
        ["vibration"] = "mm/s",
        ["flow"] = "L/min",
    };

    private const string GeohashAlphabet = "0123456789bcdefghjkmnpqrstuvwxyz"; // standard geohash base32 alphabet

    private readonly record struct Hierarchy(int SensorsPerLocation, int Locations, int LocationsPerRegion);

    public static async Task Run(ProducerConfig producerConfig, Options o)
    {
        var totalDuration = TimeSpan.FromMinutes(o.Minutes);
        var anomalyStartOffset = TimeSpan.FromMinutes(o.AnomalyOffsetMin);

        var tickInterval = TimeSpan.FromSeconds((double)o.Sensors / o.Rps);
        if (tickInterval <= TimeSpan.Zero)
        {
            tickInterval = TimeSpan.FromMilliseconds(1); // safety floor
        }

        var hierarchy = new Hierarchy(
            SensorsPerLocation: Math.Max(1, o.Sensors / Math.Max(1, o.Locations)),
            Locations: Math.Max(1, o.Locations),
            LocationsPerRegion: Math.Max(1, o.LocationsPerRegion));

        using var cts = new CancellationTokenSource(totalDuration);
        var sw = Stopwatch.StartNew();

        using var readingsProducer = new ProducerBuilder<string, SensorReadingRawData>(producerConfig)
            .SetValueSerializer(new AvroSerializer<SensorReadingRawData>())
            .Build();
        using var metadataProducer = new ProducerBuilder<string, SensorMetadata>(producerConfig)
            .SetValueSerializer(new AvroSerializer<SensorMetadata>())
            .Build();

        // Stable ids for even partition spread: the same convention as in the steady scenario, and
        // shared by both streams (one runId ties readings + metadata + locations together).
        string runId = DateTime.UtcNow.ToString("yyyyMMdd'T'HHmmss'Z'");
        var sensors = Enumerable.Range(0, o.Sensors)
            .Select(i => $"SENSOR{i:00000000}#{runId}")
            .ToArray();

        int anomalyCount = (int)Math.Floor(o.Sensors * o.AnomalyShare);
        var anomalySet = new HashSet<int>(Enumerable.Range(0, anomalyCount));

        Console.WriteLine(
            $"RunId={runId}, sensors={o.Sensors}, totalDuration={totalDuration}, targetRPS={o.Rps}, " +
            $"tick={tickInterval.TotalMilliseconds:N2} ms, anomalies={anomalyCount} (start @ {anomalyStartOffset}), " +
            $"anomalyMode={o.AnomalyMode}, " +
            $"locations={hierarchy.Locations}, sensorsPerLocation={hierarchy.SensorsPerLocation}, " +
            $"locationsPerRegion={hierarchy.LocationsPerRegion}, metadataUpdateEvery={o.MetadataUpdateMinutes}m, " +
            $"metadataUpdateShare={o.MetadataUpdateShare}");

        var start = DateTime.UtcNow;
        long runStartEpochMs = ToEpochMillis(start);
        Console.WriteLine($"LOADDRIVER_START {start:yyyy-MM-ddTHH:mm:ss.fffZ}");

        long produced = 0, dropped = 0;
        long metadataProduced = 0, metadataDropped = 0, metadataVersions = 1; // the initial dump counts as version 1

        // Sustained mode: the anomaly rule is |last reading - running window average| > 5, recomputed on
        // every add() and overwritten each time. So a constant int.MaxValue burst ("edge") only reads as
        // anomalous for the one window that straddles the onset (the average is still catching up); once a
        // window's readings are entirely int.MaxValue the average converges to it and the deviation collapses
        // to ~0, so later windows of the same sensor are not flagged. "sustained" instead alternates the value
        // every tick between 10 and int.MaxValue, so the window average settles mid-range and the last reading
        // of every window, whichever parity it lands on, always deviates far past the threshold.
        bool sustained = o.AnomalyMode == "sustained";

        var readingsTask = Task.Run(async () =>
        {
            var freq = (double)Stopwatch.Frequency;
            long tickIndex = 0;
            while (!cts.IsCancellationRequested)
            {
                long tickStartTicks = Stopwatch.GetTimestamp();
                bool emitAnomalies = sw.Elapsed >= anomalyStartOffset;
                bool tickIsHigh = (tickIndex % 2) == 0; // sustained mode's tick-parity alternation

                // One event per sensor per tick -> aggregate RPS ~= sensorCount / tickInterval.
                // Inner loop of Scenarios.SteadyConstantRate (Program.cs) plus the sustained mode.
                for (int idx = 0; idx < sensors.Length; idx++)
                {
                    string sid = sensors[idx];

                    int value = 10;
                    if (emitAnomalies && anomalySet.Contains(idx))
                    {
                        // edge: constant spike, matches the accumulator's threshold logic (rising-edge
                        // only). sustained: alternate spike/normal per tick so every window re-triggers.
                        value = (!sustained || tickIsHigh) ? int.MaxValue : 10;
                    }

                    var msg = new Message<string, SensorReadingRawData>
                    {
                        Key = sid,
                        Value = new SensorReadingRawData
                        {
                            sensorId = sid,
                            timestamp = GetCurrentTimestampUtc(),
                            value = value
                        }
                    };
                    try
                    {
                        readingsProducer.Produce(Constants.Kafka.RawSensorReadingInputTopic, msg);
                        produced++;
                    }
                    catch (ProduceException<string, SensorReadingRawData> ex) when (ex.Error.Code == ErrorCode.Local_QueueFull)
                    {
                        // internal send queue is full (broker/sink can't keep up): drain callbacks and
                        // count the drop instead of dying silently, so the run is reported as degraded.
                        dropped++;
                        readingsProducer.Poll(TimeSpan.FromMilliseconds(50));
                    }
                }
                tickIndex++;

                long nowTicks = Stopwatch.GetTimestamp();
                var elapsed = TimeSpan.FromSeconds((nowTicks - tickStartTicks) / freq);
                var sleep = tickInterval - elapsed;
                if (sleep > TimeSpan.Zero)
                {
                    try { await Task.Delay(sleep, cts.Token); } catch { /* canceled */ }
                }
            }
        }, cts.Token);

        var metadataTask = Task.Run(async () =>
        {
            var (p0, d0) = EmitMetadataBatch(
                metadataProducer, sensors, runId, hierarchy,
                firmwareVersion: "fw-1.0.0", version: 0, updatedAtEpochMs: runStartEpochMs,
                indices: Enumerable.Range(0, sensors.Length));
            metadataProduced += p0;
            metadataDropped += d0;

            var updateInterval = TimeSpan.FromMinutes(Math.Max(1, o.MetadataUpdateMinutes));
            int updateSubsetSize = Math.Max(1, (int)Math.Round(sensors.Length * o.MetadataUpdateShare));
            var rng = new Random(12345); // fixed seed: reproducible subset selection across repetitions

            while (!cts.IsCancellationRequested)
            {
                try { await Task.Delay(updateInterval, cts.Token); }
                catch (TaskCanceledException) { break; }
                if (cts.IsCancellationRequested) break;

                metadataVersions++;
                var subset = SampleIndices(rng, sensors.Length, updateSubsetSize);
                var (p, d) = EmitMetadataBatch(
                    metadataProducer, sensors, runId, hierarchy,
                    firmwareVersion: $"fw-1.0.{metadataVersions - 1}", version: (int)(metadataVersions - 1),
                    updatedAtEpochMs: ToEpochMillis(DateTime.UtcNow), indices: subset);
                metadataProduced += p;
                metadataDropped += d;
            }
        }, cts.Token);

        try { await Task.Delay(totalDuration, cts.Token); }
        catch (TaskCanceledException) { /* run completed */ }
        finally
        {
            cts.Cancel();
            try { await readingsTask; } catch { /* ignore */ }
            try { await metadataTask; } catch { /* ignore */ }

            readingsProducer.Flush(TimeSpan.FromSeconds(30));
            metadataProducer.Flush(TimeSpan.FromSeconds(30));

            var end = DateTime.UtcNow;
            Console.WriteLine($"RunId={runId}  TotalElapsed={sw.Elapsed}  produced={produced}  dropped={dropped}");
            Console.WriteLine($"LOADDRIVER_END {end:yyyy-MM-ddTHH:mm:ss.fffZ}");
            Console.WriteLine($"LOADDRIVER_DROPPED {dropped}");
            Console.WriteLine($"LOADDRIVER_METADATA produced={metadataProduced} versions={metadataVersions}");
            if (dropped > 0)
            {
                Console.Error.WriteLine(
                    $"warning: {dropped} readings record(s) dropped (Local_QueueFull): the producer could not " +
                    $"sustain the target rate; treat this run's throughput as degraded.");
            }
            if (metadataDropped > 0)
            {
                Console.Error.WriteLine($"warning: {metadataDropped} metadata record(s) dropped (Local_QueueFull).");
            }
        }
    }

    private static (long produced, long dropped) EmitMetadataBatch(
        IProducer<string, SensorMetadata> producer, string[] sensors, string runId, Hierarchy hierarchy,
        string firmwareVersion, int version, long updatedAtEpochMs, IEnumerable<int> indices)
    {
        long produced = 0, dropped = 0;
        foreach (int i in indices)
        {
            var metadata = BuildMetadata(sensors[i], i, runId, hierarchy, firmwareVersion, version, updatedAtEpochMs);
            var msg = new Message<string, SensorMetadata> { Key = sensors[i], Value = metadata };
            try
            {
                producer.Produce(MetadataTopic, msg);
                produced++;
            }
            catch (ProduceException<string, SensorMetadata> ex) when (ex.Error.Code == ErrorCode.Local_QueueFull)
            {
                dropped++;
                producer.Poll(TimeSpan.FromMilliseconds(50));
            }
        }
        return (produced, dropped);
    }

    /// <summary>
    /// Builds one SensorMetadata record. Sensor-level fields (sensorType, manufacturer, unit,
    /// samplingHz, calibrationOffset) are deterministic functions of the sensor index <paramref name="i"/>
    /// (plus the update <paramref name="version"/> for calibrationOffset's small per-update nudge:
    /// each update round is a new content version). locationBlock's fields are deterministic functions of
    /// locationIndex/regionIndex and the run id only, never of <paramref name="i"/> beyond selecting which location
    /// the sensor belongs to, so every sensor of one location produces a byte-identical LocationBlock (the
    /// location part of the shared subgraph that dedup targets), and it never changes across metadata updates.
    /// </summary>
    private static SensorMetadata BuildMetadata(
        string sensorId, int i, string runId, Hierarchy hierarchy,
        string firmwareVersion, int version, long updatedAtEpochMs)
    {
        int locationIndex = Math.Min(i / hierarchy.SensorsPerLocation, hierarchy.Locations - 1);
        int regionIndex = locationIndex / hierarchy.LocationsPerRegion;

        string sensorType = SensorTypes[i % SensorTypes.Length];

        return new SensorMetadata
        {
            sensorId = sensorId,
            sensorType = sensorType,
            manufacturer = Manufacturers[(i / 3) % Manufacturers.Length],
            unit = UnitBySensorType[sensorType],
            samplingHz = 1.0 + (i % 10),                                // 1..10 Hz, pure fn of i
            calibrationOffset = ((i % 21) - 10) * 0.01 + version * 0.001, // base +/-0.10, nudged per update
            firmwareVersion = firmwareVersion,
            updatedAt = updatedAtEpochMs,
            locationBlock = BuildLocationBlock(locationIndex, regionIndex, runId)
        };
    }

    private static LocationBlock BuildLocationBlock(int locationIndex, int regionIndex, string runId) => new()
    {
        // locationId is the only run-scoped field (matches sensorId's convention) so different
        // repetitions never collide in shared indices/topics; the rest are stable labels, pure
        // functions of locationIndex/regionIndex only.
        locationId = $"LOC{locationIndex:00000}#{runId}",
        locationName = $"Location-{locationIndex:00000}",
        region = $"REGION{regionIndex:0000}",
        facilityType = FacilityTypes[locationIndex % FacilityTypes.Length],
        geohash = BuildGeohash(locationIndex)
    };

    private static string BuildGeohash(int locationIndex)
    {
        // Not a real geocode: a deterministic, geohash-shaped (base32) string derived solely from
        // locationIndex, so every sensor of a location gets the byte-identical value.
        var chars = new char[8];
        long v = ((long)locationIndex + 1) * 2654435761L; // Knuth multiplicative mixing
        if (v < 0) v = -v;
        for (int p = 7; p >= 0; p--)
        {
            chars[p] = GeohashAlphabet[(int)(v % GeohashAlphabet.Length)];
            v /= GeohashAlphabet.Length;
        }
        return new string(chars);
    }

    private static int[] SampleIndices(Random rng, int n, int k)
    {
        k = Math.Min(k, n);
        // Partial Fisher-Yates shuffle, deterministic given a seeded Random, O(n) per call (fine:
        // called once per --metadata-update-min interval, not per tick).
        var arr = Enumerable.Range(0, n).ToArray();
        for (int i = 0; i < k; i++)
        {
            int j = i + rng.Next(n - i);
            (arr[i], arr[j]) = (arr[j], arr[i]);
        }
        return arr[..k];
    }

    private static long GetCurrentTimestampUtc() =>
        (long)(DateTime.UtcNow - DateTime.UnixEpoch).TotalMilliseconds;

    private static long ToEpochMillis(DateTime utc) =>
        (long)(utc - DateTime.UnixEpoch).TotalMilliseconds;
}
