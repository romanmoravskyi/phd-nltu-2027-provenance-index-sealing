using System.Diagnostics;
using Confluent.Kafka;
using org.romanmoravskyi.phd.avro.input;
using PhD.Flink.Test.Common;
using PhD.Flink.Test.Common.Serialization;

// PhD.Flink.LoadDriver: headless workload generator for the experiment scripts.
//
// Parameterised entirely on the command line, so a script can drive any run. One event per sensor per
// tick; aggregate rate ≈ sensors / tick == target records per second. Anomalies (value = int.MaxValue)
// switch on after an onset offset for a fixed share of sensors.
//
// Usage (from the repository root):
//   dotnet run -c Release --project src/experiments/shared/load-driver -- \
//       --scenario steady --sensors 5000 --rps 15000 --minutes 3 \
//       --anomaly-offset-min 1 --anomaly-share 0.3 --bootstrap localhost:9092
//
// Prints machine-readable markers the calling script can parse:
//   LOADDRIVER_START <iso8601-utc>
//   LOADDRIVER_END   <iso8601-utc>
//   LOADDRIVER_DROPPED <count>
//   LOADDRIVER_METADATA produced=<count> versions=<count>   ("storage" scenario only)
// Exit code 0 when the run ends, also if records were dropped; 2 for an unknown --scenario.

var opts = CliArgs.Parse(args);
Console.WriteLine($"scenario={opts.Scenario} sensors={opts.Sensors} rps={opts.Rps} minutes={opts.Minutes} " +
                  $"anomalyOffsetMin={opts.AnomalyOffsetMin} anomalyShare={opts.AnomalyShare} anomalyMode={opts.AnomalyMode} bootstrap={opts.Bootstrap}");

var producerConfig = new ProducerConfig { BootstrapServers = opts.Bootstrap };

switch (opts.Scenario)
{
    case "steady":
        await Scenarios.SteadyConstantRate(producerConfig, opts);
        break;
    case "storage":
        // The same steady readings stream plus a concurrent sensor-metadata stream (join input) with a
        // tunable hierarchical sharing degree. See StorageScenario.cs.
        await StorageScenario.Run(producerConfig, opts);
        break;
    default:
        Console.Error.WriteLine($"error: unknown --scenario '{opts.Scenario}' (supported: steady, storage)");
        Environment.Exit(2);
        break;
}

return 0;

// ---------------------------------------------------------------------------------------------

internal static class Scenarios
{
    /// <summary>
    /// Constant-rate steady run with a delayed anomaly burst.
    /// </summary>
    public static async Task SteadyConstantRate(ProducerConfig producerConfig, Options o)
    {
        var totalDuration = TimeSpan.FromMinutes(o.Minutes);
        var anomalyStartOffset = TimeSpan.FromMinutes(o.AnomalyOffsetMin);

        var tickInterval = TimeSpan.FromSeconds((double)o.Sensors / o.Rps);
        if (tickInterval <= TimeSpan.Zero)
        {
            tickInterval = TimeSpan.FromMilliseconds(1); // safety floor
        }

        using var cts = new CancellationTokenSource(totalDuration);
        var sw = Stopwatch.StartNew();

        using var producer = new ProducerBuilder<string, SensorReadingRawData>(producerConfig)
            .SetValueSerializer(new AvroSerializer<SensorReadingRawData>())
            .Build();

        // Stable ids for even partition spread
        string runId = DateTime.UtcNow.ToString("yyyyMMdd'T'HHmmss'Z'");
        var sensors = Enumerable.Range(0, o.Sensors)
            .Select(i => $"SENSOR{i:00000000}#{runId}")
            .ToArray();

        int anomalyCount = (int)Math.Floor(o.Sensors * o.AnomalyShare);
        var anomalySet = new HashSet<int>(Enumerable.Range(0, anomalyCount));

        Console.WriteLine(
            $"RunId={runId}, sensors={o.Sensors}, totalDuration={totalDuration}, targetRPS={o.Rps}, " +
            $"tick={tickInterval.TotalMilliseconds:N2} ms, anomalies={anomalyCount} (start @ {anomalyStartOffset})");

        var start = DateTime.UtcNow;
        Console.WriteLine($"LOADDRIVER_START {start:yyyy-MM-ddTHH:mm:ss.fffZ}");

        long produced = 0, dropped = 0;
        var produceTask = Task.Run(async () =>
        {
            var freq = (double)Stopwatch.Frequency;
            int baseIdx = 0;
            while (!cts.IsCancellationRequested)
            {
                long tickStartTicks = Stopwatch.GetTimestamp();
                bool emitAnomalies = sw.Elapsed >= anomalyStartOffset;

                // One event per sensor per tick -> aggregate RPS ~= sensorCount / tickInterval
                for (int i = 0; i < sensors.Length; i++)
                {
                    int idx = (baseIdx + i) % sensors.Length;
                    string sid = sensors[idx];

                    int value = 10;
                    if (emitAnomalies && anomalySet.Contains(idx))
                    {
                        value = int.MaxValue; // tall spike, matches the accumulator's threshold logic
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
                        producer.Produce(Constants.Kafka.RawSensorReadingInputTopic, msg);
                        produced++;
                    }
                    catch (ProduceException<string, SensorReadingRawData> ex) when (ex.Error.Code == ErrorCode.Local_QueueFull)
                    {
                        // internal send queue is full (broker/sink can't keep up): drain callbacks and
                        // count the drop instead of dying silently, so the run is reported as degraded.
                        dropped++;
                        producer.Poll(TimeSpan.FromMilliseconds(50));
                    }
                }
                baseIdx = (baseIdx + sensors.Length) % sensors.Length;

                long nowTicks = Stopwatch.GetTimestamp();
                var elapsed = TimeSpan.FromSeconds((nowTicks - tickStartTicks) / freq);
                var sleep = tickInterval - elapsed;
                if (sleep > TimeSpan.Zero)
                {
                    try { await Task.Delay(sleep, cts.Token); } catch { /* canceled */ }
                }
            }
        }, cts.Token);

        try { await Task.Delay(totalDuration, cts.Token); }
        catch (TaskCanceledException) { /* run completed */ }
        finally
        {
            cts.Cancel();
            try { await produceTask; } catch { /* ignore */ }
            producer.Flush(TimeSpan.FromSeconds(30));

            var end = DateTime.UtcNow;
            Console.WriteLine($"RunId={runId}  TotalElapsed={sw.Elapsed}  produced={produced}  dropped={dropped}");
            Console.WriteLine($"LOADDRIVER_END {end:yyyy-MM-ddTHH:mm:ss.fffZ}");
            Console.WriteLine($"LOADDRIVER_DROPPED {dropped}");
            if (dropped > 0)
            {
                Console.Error.WriteLine(
                    $"warning: {dropped} record(s) dropped (Local_QueueFull): the producer could not sustain " +
                    $"the target rate; treat this run's throughput as degraded.");
            }
        }
    }

    private static long GetCurrentTimestampUtc() =>
        (long)(DateTime.UtcNow - DateTime.UnixEpoch).TotalMilliseconds;
}

internal sealed record Options(
    string Scenario, int Sensors, int Rps, int Minutes,
    int AnomalyOffsetMin, double AnomalyShare, string Bootstrap,
    // "storage" scenario only, ignored by "steady". These drive the sharing degree; see StorageScenario.cs.
    int Locations, int LocationsPerRegion, int MetadataUpdateMinutes, double MetadataUpdateShare,
    // Anomaly re-trigger mode, "storage" scenario only ("steady" never reads this field). "edge" (default)
    // is a constant burst after the onset. "sustained" alternates the anomalous value every tick so the
    // window average never converges and every window re-triggers. See StorageScenario.cs.
    string AnomalyMode);

internal static class CliArgs
{
    public static Options Parse(string[] args)
    {
        var m = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i < args.Length - 1; i += 2)
        {
            var key = args[i].TrimStart('-');
            m[key] = args[i + 1];
        }
        if (args.Length % 2 != 0)
        {
            Console.Error.WriteLine($"warning: trailing argument '{args[^1]}' has no value and was ignored");
        }

        string Get(string k, string def) => m.TryGetValue(k, out var v) ? v : def;

        string anomalyMode = Get("anomaly-mode", "edge");
        if (anomalyMode != "edge" && anomalyMode != "sustained")
        {
            Console.Error.WriteLine(
                $"warning: unknown --anomaly-mode '{anomalyMode}' (supported: edge, sustained); treating as 'edge'");
            anomalyMode = "edge";
        }

        return new Options(
            Scenario: Get("scenario", "steady"),
            Sensors: int.Parse(Get("sensors", "5000")),
            Rps: int.Parse(Get("rps", "15000")),
            Minutes: int.Parse(Get("minutes", "3")),
            AnomalyOffsetMin: int.Parse(Get("anomaly-offset-min", "1")),
            AnomalyShare: double.Parse(Get("anomaly-share", "0.3"), System.Globalization.CultureInfo.InvariantCulture),
            Bootstrap: Get("bootstrap", "localhost:9092"),
            Locations: int.Parse(Get("locations", "100")),
            LocationsPerRegion: int.Parse(Get("locations-per-region", "10")),
            MetadataUpdateMinutes: int.Parse(Get("metadata-update-min", "5")),
            MetadataUpdateShare: double.Parse(Get("metadata-update-share", "0.05"), System.Globalization.CultureInfo.InvariantCulture),
            AnomalyMode: anomalyMode);
    }
}
