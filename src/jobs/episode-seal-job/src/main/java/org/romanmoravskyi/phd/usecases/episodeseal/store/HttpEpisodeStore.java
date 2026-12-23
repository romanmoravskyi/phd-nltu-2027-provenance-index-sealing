package org.romanmoravskyi.phd.usecases.episodeseal.store;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.java.utils.ParameterTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.TreeMap;

/**
 * OpenSearch REST implementation of {@link EpisodeStore}. Same client shape as
 * {@code OpenSearchAdminClient} (one {@link HttpClient}, Jackson), but it throws on a failure. Only a failed log
 * write and a force-merge that outlasts its timeout are logged instead.
 *
 * <p>Parameters: {@code sink.opensearch.hostname}/{@code sink.opensearch.port} (shared with the sink),
 * {@code sink.opensearch.provenance.detailed.alias}, {@code episode.seal.count.pattern}
 * (default {@code provenance-detailed-*}), {@code episode.seal.log.index} (default {@code episode-seal-log}),
 * {@code episode.seal.request.timeout.ms} (default 10000), {@code episode.seal.merge.timeout.ms} (default 30000).
 */
public class HttpEpisodeStore implements EpisodeStore {

    private static final Logger LOG = LoggerFactory.getLogger(HttpEpisodeStore.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String baseUrl;
    private final String alias;
    private final String countPattern;
    private final String logIndex;
    private final long requestTimeoutMs;
    private final long mergeTimeoutMs;

    private transient HttpClient http;

    public HttpEpisodeStore(ParameterTool p) {
        this.baseUrl = "http://" + p.get("sink.opensearch.hostname", "localhost") + ":" + p.getInt("sink.opensearch.port", 9200);
        this.alias = p.get("sink.opensearch.provenance.detailed.alias", "provenance-detailed-write");
        this.countPattern = p.get("episode.seal.count.pattern", "provenance-detailed-*");
        this.logIndex = p.get("episode.seal.log.index", "episode-seal-log");
        this.requestTimeoutMs = p.getLong("episode.seal.request.timeout.ms", 10_000L);
        this.mergeTimeoutMs = p.getLong("episode.seal.merge.timeout.ms", 30_000L);
    }

    @Override
    public void open() {
        http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(requestTimeoutMs))
                .build();
    }

    @Override
    public void refresh() throws Exception {
        ok(send("POST", "/" + countPattern + "/_refresh?ignore_unavailable=true&allow_no_indices=true", null, requestTimeoutMs),
                "refresh " + countPattern);
    }

    @Override
    public Map<String, Map<Integer, Long>> countByIndexAndEpisode() throws Exception {
        String body = "{\"size\":0,\"track_total_hits\":true,\"aggs\":{\"idx\":{\"terms\":{\"field\":\"_index\",\"size\":1000},"
                + "\"aggs\":{\"ep\":{\"terms\":{\"field\":\"episodeSeq\",\"size\":10000}}}}}}";
        HttpResponse<String> r = send("POST", "/" + countPattern + "/_search?ignore_unavailable=true&allow_no_indices=true",
                body, requestTimeoutMs);
        ok(r, "count " + countPattern);
        JsonNode root = MAPPER.readTree(r.body());
        if (root.path("_shards").path("failed").asInt(0) > 0) {
            throw new IOException("count " + countPattern + ": shard failures: " + root.path("_shards"));
        }
        Map<String, Map<Integer, Long>> out = new TreeMap<>();
        for (JsonNode b : root.path("aggregations").path("idx").path("buckets")) {
            Map<Integer, Long> perEpisode = new TreeMap<>();
            for (JsonNode e : b.path("ep").path("buckets")) {
                perEpisode.put(e.path("key").asInt(), e.path("doc_count").asLong());
            }
            out.put(b.path("key").asText(), perEpisode);
        }
        return out;
    }

    @Override
    public String writeIndex() throws Exception {
        HttpResponse<String> r = send("GET", "/_alias/" + alias, null, requestTimeoutMs);
        if (r.statusCode() == 404) {
            return null;
        }
        ok(r, "resolve alias " + alias);
        JsonNode root = MAPPER.readTree(r.body());
        var names = root.fieldNames();
        while (names.hasNext()) {
            String name = names.next();
            if (root.path(name).path("aliases").path(alias).path("is_write_index").asBoolean(false)) {
                return name;
            }
        }
        return null;
    }

    @Override
    public String rollover() throws Exception {
        HttpResponse<String> r = send("POST", "/" + alias + "/_rollover", "{}", requestTimeoutMs);
        ok(r, "rollover " + alias);
        JsonNode root = MAPPER.readTree(r.body());
        String oldIndex = root.path("old_index").asText(null);
        if (oldIndex == null || oldIndex.isEmpty() || !root.path("rolled_over").asBoolean(false)) {
            throw new IOException("rollover " + alias + " did not roll over: " + r.body());
        }
        return oldIndex;
    }

    @Override
    public void blockWrites(String index) throws Exception {
        ok(send("PUT", "/" + index + "/_settings", "{\"index.blocks.write\":true}", requestTimeoutMs),
                "write block " + index);
    }

    @Override
    public void forceMergeToOneSegment(String index) throws Exception {
        try {
            ok(send("POST", "/" + index + "/_forcemerge?max_num_segments=1", null, mergeTimeoutMs), "forcemerge " + index);
        } catch (HttpTimeoutException e) {
            // The merge continues on the server; the external sampler reads the segment count.
            LOG.warn("forcemerge of '{}' not confirmed within {} ms (continues server-side)", index, mergeTimeoutMs);
        }
    }

    @Override
    public void log(String id, Map<String, Object> document) {
        try {
            String json = MAPPER.writeValueAsString(document);
            HttpResponse<String> r = send("PUT", "/" + logIndex + "/_doc/" + URLEncoder.encode(id, StandardCharsets.UTF_8),
                    json, requestTimeoutMs);
            if (r.statusCode() / 100 != 2) {
                LOG.warn("seal log write {} -> HTTP {}: {}", id, r.statusCode(), r.body());
            }
        } catch (Exception e) {
            LOG.warn("seal log write {} failed: {}", id, e.toString());
        }
    }

    private static void ok(HttpResponse<String> r, String what) throws IOException {
        if (r == null || r.statusCode() / 100 != 2) {
            throw new IOException(what + " -> HTTP " + (r == null ? "n/a" : r.statusCode() + ": " + r.body()));
        }
    }

    private HttpResponse<String> send(String method, String path, String jsonBody, long timeoutMs) throws Exception {
        if (http == null) {
            open();
        }
        HttpRequest.Builder b = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .timeout(Duration.ofMillis(timeoutMs))
                .header("Accept", "application/json");
        if (jsonBody != null) {
            b.header("Content-Type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofString(jsonBody, StandardCharsets.UTF_8));
        } else {
            b.method(method, HttpRequest.BodyPublishers.noBody());
        }
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }
}
