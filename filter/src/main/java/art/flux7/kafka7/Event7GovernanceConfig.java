package art.flux7.kafka7;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Filter configuration, deserialized by Kroxylicious from the {@code config}
 * block of the filter definition (Jackson).
 *
 * @param baseUrl         event7 backend base URL
 * @param verdictPath     verdict endpoint path, {@code %d} replaced by the schema ID
 * @param cacheTtlSeconds verdict cache TTL — align with event7's Redis TTL (300s)
 * @param failOpen        forward when event7 is unreachable or the schema ID is unknown
 * @param blockOnWarn     treat WARN verdicts as FAIL
 * @param allowUnframed   forward records that do not carry the SR wire format
 */
public record Event7GovernanceConfig(
        String baseUrl,
        String verdictPath,
        long cacheTtlSeconds,
        boolean failOpen,
        boolean blockOnWarn,
        boolean allowUnframed) {

    @JsonCreator
    public Event7GovernanceConfig(
            @JsonProperty(value = "baseUrl", required = true) String baseUrl,
            @JsonProperty("verdictPath") String verdictPath,
            @JsonProperty("cacheTtlSeconds") Long cacheTtlSeconds,
            @JsonProperty("failOpen") Boolean failOpen,
            @JsonProperty("blockOnWarn") Boolean blockOnWarn,
            @JsonProperty("allowUnframed") Boolean allowUnframed) {
        this(baseUrl,
                verdictPath != null ? verdictPath : "/api/v1/schemas/ids/%d/verdict",
                cacheTtlSeconds != null ? cacheTtlSeconds : 300L,
                failOpen != null ? failOpen : true,
                blockOnWarn != null ? blockOnWarn : false,
                allowUnframed != null ? allowUnframed : true);
    }
}
