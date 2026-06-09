package art.flux7.kafka7;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Async HTTP client for event7 verdicts, with a local TTL cache so the produce
 * hot path only pays one HTTP round-trip per unknown schema ID.
 *
 * <p>The verdict endpoint does not exist in event7 yet (see README) — until it
 * does, point {@code verdictPath} at a stub.</p>
 */
final class Event7Client {

    enum Verdict {
        PASS, WARN, FAIL, UNKNOWN;

        /** Severity order: FAIL > WARN > PASS > UNKNOWN. */
        Verdict worst(Verdict other) {
            return this.ordinal() >= other.ordinal() ? this : other;
        }
    }

    // Verdict extraction kept regex-based to avoid shading Jackson into the filter JAR.
    private static final Pattern VERDICT_FIELD = Pattern.compile("\"verdict\"\\s*:\\s*\"(PASS|WARN|FAIL)\"");

    private record CachedVerdict(Verdict verdict, long expiresAtMillis) {}

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(2))
            .build();
    private final Map<Integer, CachedVerdict> cache = new ConcurrentHashMap<>();
    private final Event7GovernanceConfig config;

    Event7Client(Event7GovernanceConfig config) {
        this.config = config;
    }

    /** Worst verdict across all schema IDs found in a Produce request. */
    CompletionStage<Verdict> worstVerdict(Set<Integer> schemaIds) {
        CompletableFuture<Verdict> result = CompletableFuture.completedFuture(Verdict.UNKNOWN);
        for (int id : schemaIds) {
            CompletionStage<Verdict> v = verdictFor(id);
            result = result.thenCombine(v, Verdict::worst);
        }
        return result;
    }

    private CompletionStage<Verdict> verdictFor(int schemaId) {
        long now = System.currentTimeMillis();
        CachedVerdict cached = cache.get(schemaId);
        if (cached != null && cached.expiresAtMillis() > now) {
            return CompletableFuture.completedFuture(cached.verdict());
        }

        URI uri = URI.create(config.baseUrl() + config.verdictPath().formatted(schemaId));
        HttpRequest request = HttpRequest.newBuilder(uri)
                .timeout(Duration.ofSeconds(2))
                .GET()
                .build();

        return http.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .thenApply(response -> response.statusCode() == 200
                        ? parseVerdict(response.body())
                        : Verdict.UNKNOWN)
                .exceptionally(e -> Verdict.UNKNOWN)
                .thenApply(verdict -> {
                    // UNKNOWN is cached too: an event7 outage must not turn into a retry storm.
                    cache.put(schemaId, new CachedVerdict(
                            verdict, now + config.cacheTtlSeconds() * 1000));
                    return verdict;
                });
    }

    private static Verdict parseVerdict(String body) {
        Matcher m = VERDICT_FIELD.matcher(body);
        return m.find() ? Verdict.valueOf(m.group(1)) : Verdict.UNKNOWN;
    }
}
