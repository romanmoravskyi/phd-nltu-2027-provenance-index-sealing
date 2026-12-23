package org.romanmoravskyi.phd.usecases.storageprovenance.function;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Minimal OpenSearch admin REST client used by {@link StorageLifecycleCoordinator}.
 *
 * <p>A single {@link HttpClient} with short connect and request timeouts, JSON via Jackson, and
 * <b>log-and-continue on every failure</b>: no method throws. The coordinator is a lifecycle <i>hint</i>,
 * never a correctness dependency, so the job must survive OpenSearch being slow, not yet set up, or briefly
 * unavailable: a failed call returns {@code null}/{@code false} and the coordinator records an
 * {@code actionFailures} metric and moves on.
 *
 * <p>Operations. This job calls only the last two; the first two are left from an earlier job, and the
 * {@code EpisodeSealer} closes indices through its own client ({@code HttpEpisodeStore}):
 * <ol>
 *   <li>{@link #rollover(String)}: not called in this job. {@code POST /<alias>/_rollover} (unconditional),
 *       returning the sealed {@code old_index} from the response so the caller can age it.</li>
 *   <li>{@link #forceMerge(String, int)}: not called in this job.
 *       {@code POST /<index>/_forcemerge?max_num_segments=N}. This is the potentially slow step; a client-side
 *       timeout is treated as "issued, merge continues on the server" (returns {@code true}) rather than a
 *       failure, so the bounded request timeout keeps the parallelism-1 coordinator responsive without reporting
 *       a normal long merge as an error.</li>
 *   <li>{@link #resolveWriteIndex(String)}: {@code GET /_alias/<alias>}, returning the index that has
 *       {@code is_write_index=true}.</li>
 *   <li>{@link #putRefreshInterval(String, String)}: {@code PUT /<index>/_settings
 *       {"index.refresh_interval":"…"}}.</li>
 * </ol>
 *
 * <p>Base URL is {@code http://<host>:<port>} from {@code sink.opensearch.hostname}/{@code sink.opensearch.port}.
 */
public class OpenSearchAdminClient {

    private static final Logger LOG = LoggerFactory.getLogger(OpenSearchAdminClient.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String baseUrl;              // http://host:port
    private final Duration requestTimeout;
    private final HttpClient http;

    public OpenSearchAdminClient(String host, int port, Duration timeout) {
        this.baseUrl = "http://" + host + ":" + port;
        this.requestTimeout = timeout;
        this.http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(timeout)
                .build();
    }

    /**
     * Unconditionally roll over a write alias.
     *
     * @return the sealed physical index name ({@code old_index}) on success, or {@code null} on any failure
     *         (non-2xx, timeout, connection error, missing field); the caller then skips the aging steps.
     */
    public String rollover(String alias) {
        try {
            HttpResponse<String> response = send("POST", "/" + alias + "/_rollover", "{}");
            if (response == null || response.statusCode() / 100 != 2) {
                LOG.warn("rollover of alias '{}' -> HTTP {}", alias,
                        response == null ? "n/a" : response.statusCode());
                return null;
            }
            JsonNode body = MAPPER.readTree(response.body());
            String oldIndex = body.path("old_index").asText(null);
            if (oldIndex == null || oldIndex.isEmpty()) {
                LOG.warn("rollover of alias '{}' returned no old_index (body: {})", alias, response.body());
                return null;
            }
            return oldIndex;
        } catch (Exception e) {
            LOG.warn("rollover of alias '{}' failed: {}", alias, e.toString());
            return null;
        }
    }

    /**
     * Force-merge an index down to {@code maxSegments} segments.
     *
     * @return {@code true} if the merge was issued and either completed 2xx or is still running server-side
     *         after a client-side timeout; {@code false} on a definite failure (non-2xx, connection error).
     */
    public boolean forceMerge(String index, int maxSegments) {
        try {
            HttpResponse<String> response = send("POST",
                    "/" + index + "/_forcemerge?max_num_segments=" + maxSegments, null);
            if (response == null || response.statusCode() / 100 != 2) {
                LOG.warn("forcemerge of '{}' -> HTTP {}", index,
                        response == null ? "n/a" : response.statusCode());
                return false;
            }
            return true;
        } catch (HttpTimeoutException te) {
            // A force-merge can outlast the short request timeout; the merge proceeds server-side. Treat it
            // as issued so it is not mislabelled a failure, and keep the coordinator responsive.
            LOG.info("forcemerge of '{}' not confirmed within {} ms (continues server-side)",
                    index, requestTimeout.toMillis());
            return true;
        } catch (Exception e) {
            LOG.warn("forcemerge of '{}' failed: {}", index, e.toString());
            return false;
        }
    }

    /**
     * Resolve the physical index a write alias currently points at ({@code is_write_index=true}).
     *
     * <p>Needed because {@code PUT /<alias>/_settings} fans out to every index behind the alias, including sealed
     * generations, which the index policy later marks {@code read_only} (where a settings update would fail). A
     * refresh relax sent through the alias would also leave a sealed generation at the relaxed interval. The
     * coordinator must therefore target the one write index.
     *
     * @return the write index name, or {@code null} on any failure or if no member has
     *         {@code is_write_index=true}.
     */
    public String resolveWriteIndex(String alias) {
        try {
            HttpResponse<String> response = send("GET", "/_alias/" + alias, null);
            if (response == null || response.statusCode() / 100 != 2) {
                LOG.warn("resolve write index of alias '{}' -> HTTP {}", alias,
                        response == null ? "n/a" : response.statusCode());
                return null;
            }
            JsonNode body = MAPPER.readTree(response.body());
            var indexNames = body.fieldNames();
            while (indexNames.hasNext()) {
                String indexName = indexNames.next();
                if (body.path(indexName).path("aliases").path(alias).path("is_write_index").asBoolean(false)) {
                    return indexName;
                }
            }
            LOG.warn("alias '{}' has no member with is_write_index=true (body: {})", alias, response.body());
            return null;
        } catch (Exception e) {
            LOG.warn("resolve write index of alias '{}' failed: {}", alias, e.toString());
            return null;
        }
    }

    /**
     * Set {@code index.refresh_interval} on an index (or a write alias).
     *
     * @return {@code true} on a 2xx response, {@code false} on any failure.
     */
    public boolean putRefreshInterval(String index, String value) {
        try {
            String body = "{\"index.refresh_interval\":\"" + value + "\"}";
            HttpResponse<String> response = send("PUT", "/" + index + "/_settings", body);
            if (response == null || response.statusCode() / 100 != 2) {
                LOG.warn("set refresh_interval={} on '{}' -> HTTP {}", value, index,
                        response == null ? "n/a" : response.statusCode());
                return false;
            }
            return true;
        } catch (Exception e) {
            LOG.warn("set refresh_interval={} on '{}' failed: {}", value, index, e.toString());
            return false;
        }
    }

    private HttpResponse<String> send(String method, String path, String jsonBody) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .timeout(requestTimeout)
                .header("Accept", "application/json");
        if (jsonBody != null) {
            builder.header("Content-Type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofString(jsonBody, StandardCharsets.UTF_8));
        } else {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }
}
