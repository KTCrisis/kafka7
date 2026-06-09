package art.flux7.kafka7;

import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CompletionStage;

import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.message.RequestHeaderData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.record.Record;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.kroxylicious.proxy.filter.FilterContext;
import io.kroxylicious.proxy.filter.ProduceRequestFilter;
import io.kroxylicious.proxy.filter.RequestFilterResult;

/**
 * Intercepts Produce requests, extracts Confluent SR wire-format schema IDs
 * from record values, and enforces the event7 governance verdict:
 * PASS forwards, FAIL short-circuits an INVALID_RECORD response to the
 * producer, WARN forwards and logs (or rejects, with {@code blockOnWarn}).
 */
public class Event7GovernanceFilter implements ProduceRequestFilter {

    private static final Logger LOG = LoggerFactory.getLogger(Event7GovernanceFilter.class);
    private static final byte WIRE_FORMAT_MAGIC = 0x00;

    private final Event7GovernanceConfig config;
    private final Event7Client client;

    public Event7GovernanceFilter(Event7GovernanceConfig config) {
        this.config = config;
        this.client = new Event7Client(config);
    }

    @Override
    public CompletionStage<RequestFilterResult> onProduceRequest(short apiVersion,
                                                                 RequestHeaderData header,
                                                                 ProduceRequestData request,
                                                                 FilterContext context) {
        if (request.acks() == 0) {
            // acks=0 expects no response: a short-circuit rejection cannot reach
            // the producer, so enforcement is impossible without closing the
            // connection. POC choice: forward and log.
            LOG.warn("acks=0 produce from client '{}' — governance not enforceable, forwarding",
                    header.clientId());
            return context.forwardRequest(header, request);
        }

        Set<Integer> schemaIds = collectSchemaIds(request);
        if (schemaIds.isEmpty()) {
            if (config.allowUnframed()) {
                return context.forwardRequest(header, request);
            }
            return reject(request, context, "records carry no schema registry wire format");
        }

        return client.worstVerdict(schemaIds).thenCompose(verdict -> switch (verdict) {
            case PASS -> context.forwardRequest(header, request);
            case WARN -> {
                if (config.blockOnWarn()) {
                    yield reject(request, context, "event7 verdict WARN (blockOnWarn enabled)");
                }
                LOG.warn("event7 verdict WARN for schema ids {} — forwarding", schemaIds);
                yield context.forwardRequest(header, request);
            }
            case FAIL -> reject(request, context,
                    "rejected by event7 governance (schema ids " + schemaIds + ")");
            case UNKNOWN -> {
                if (config.failOpen()) {
                    LOG.warn("no event7 verdict for schema ids {} — failing open", schemaIds);
                    yield context.forwardRequest(header, request);
                }
                yield reject(request, context, "event7 verdict unavailable (failOpen disabled)");
            }
        });
    }

    /**
     * Confluent SR wire format: byte 0 = magic 0x00, bytes 1-4 = schema ID
     * (big-endian). Records without the magic byte are left to the
     * {@code allowUnframed} policy.
     */
    private static Set<Integer> collectSchemaIds(ProduceRequestData request) {
        Set<Integer> ids = new HashSet<>();
        for (ProduceRequestData.TopicProduceData topic : request.topicData()) {
            for (ProduceRequestData.PartitionProduceData partition : topic.partitionData()) {
                if (partition.records() instanceof MemoryRecords records) {
                    for (Record record : records.records()) {
                        ByteBuffer value = record.value();
                        if (value != null && value.remaining() >= 5
                                && value.get(value.position()) == WIRE_FORMAT_MAGIC) {
                            ids.add(value.getInt(value.position() + 1));
                        }
                    }
                }
            }
        }
        return ids;
    }

    /** Short-circuit an INVALID_RECORD response mirroring the request topology. */
    private static CompletionStage<RequestFilterResult> reject(ProduceRequestData request,
                                                               FilterContext context,
                                                               String reason) {
        ProduceResponseData response = new ProduceResponseData();
        for (ProduceRequestData.TopicProduceData topic : request.topicData()) {
            ProduceResponseData.TopicProduceResponse topicResponse =
                    new ProduceResponseData.TopicProduceResponse().setName(topic.name());
            for (ProduceRequestData.PartitionProduceData partition : topic.partitionData()) {
                topicResponse.partitionResponses().add(
                        new ProduceResponseData.PartitionProduceResponse()
                                .setIndex(partition.index())
                                .setErrorCode(Errors.INVALID_RECORD.code())
                                .setErrorMessage("kafka7: " + reason));
            }
            response.responses().add(topicResponse);
        }
        return context.requestFilterResultBuilder().shortCircuitResponse(response).completed();
    }
}
