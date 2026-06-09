# kafka7

**Runtime enforcement for event7 schema governance.**

event7 decides, kafka7 enforces. A Kafka wire-protocol proxy filter that intercepts
Produce requests, extracts the schema ID from the Confluent wire format, asks event7
for a governance verdict, and rejects non-compliant records before they reach the broker.

```
producer ──► kafka7 (Kroxylicious + Event7GovernanceFilter) ──► broker
                      │
                      └──► event7  POST-publish verdict (PASS / WARN / FAIL)
                           (policy decision point — rules, scoring, validation)
```

Same pattern as flux7-mesh, applied to event streams: decisions as facts in the
control plane, enforcement in a pure proxy that owns no business logic.

## Status

**POC — phase 1 (Kroxylicious chassis).** If the concept holds, phase 2 is a
standalone Go proxy built on `franz-go/kmsg` (see `docs/` roadmap in the project
memory). The Kroxylicious chassis already solves the hard 20%: broker address
rewriting in Metadata responses, protocol version negotiation, TLS.

## How it works

1. The filter implements `ProduceRequestFilter` (Kroxylicious filter API).
2. For each record value, it reads the Confluent Schema Registry wire format:
   byte 0 = magic `0x00`, bytes 1–4 = schema ID (big-endian int).
3. Schema IDs are resolved to a verdict through `Event7Client` (HTTP + local
   TTL cache, one call per unknown schema ID).
4. Verdict policy:
   - `PASS` → forward to broker
   - `WARN` → forward + log (set `blockOnWarn: true` to reject)
   - `FAIL` → short-circuit response to the producer with `INVALID_RECORD`,
     nothing reaches the broker
   - event7 unreachable / unknown ID → controlled by `failOpen` (default `true`
     for the POC; a governance outage must not take down production traffic)

## Required on the event7 side

event7's `POST /api/v1/schemas/validate` is a *pre-publish dry-run* for candidate
schemas. kafka7 needs a verdict for an *already registered* schema ID:

```
GET /api/v1/schemas/ids/{schema_id}/verdict
→ { "verdict": "PASS" | "WARN" | "FAIL", "subject": "...", "version": N }
```

Not implemented yet — it is a thin read-only endpoint over the existing
`SchemaValidatorService` + governance scoring. Until it exists, point
`verdictPath` at a stub (see `make stub`).

## Quick start

```bash
make build          # build the filter JAR (Maven via Docker, no local JDK needed)
make up             # Kafka (KRaft) + Kroxylicious with the filter mounted
make produce-ok     # produce through the proxy on a compliant topic
make produce-fail   # produce a record whose schema FAILs governance → rejected
make logs           # follow proxy logs
```

Clients connect to `localhost:9192` (proxy) instead of `localhost:9092` (broker).

## Configuration

`proxy-config/kroxylicious-config.yaml`, filter section:

| Key | Default | Description |
|-----|---------|-------------|
| `baseUrl` | `http://host.docker.internal:8000` | event7 backend |
| `verdictPath` | `/api/v1/schemas/ids/%d/verdict` | verdict endpoint, `%d` = schema ID |
| `cacheTtlSeconds` | `300` | verdict cache TTL (aligned with event7's Redis TTL) |
| `failOpen` | `true` | forward when event7 is unreachable or schema ID unknown |
| `blockOnWarn` | `false` | treat WARN as FAIL |
| `allowUnframed` | `true` | forward records without SR wire format (no magic byte) |

## Known limitations (POC)

- **`acks=0` produces are always forwarded** — the protocol expects no response,
  so a short-circuit rejection is impossible. Logged instead.
- **Produce v13+ topic IDs**: when a client references topics by UUID instead of
  name, the topic name can be empty. Doesn't affect verdicts (keyed on schema ID),
  only log readability.
- **Schema ID ≠ topic binding**: the POC validates "is this schema governed and
  compliant", not "is this schema allowed on this topic". Topic-level policy
  (TopicNameStrategy check) is the natural next increment.
- Compressed record batches are decompressed by the Kafka `MemoryRecords`
  iterator transparently — but this has a CPU cost on the produce path. Measure
  before judging.

## Versions

| Component | Version |
|-----------|---------|
| Kroxylicious | 0.20.0 (filter API `io.kroxylicious:kroxylicious-api`) |
| Kafka broker | apache/kafka 4.0.0 (KRaft, single node) |
| Java | 17 (build in Docker, nothing local) |

## License

Apache 2.0 — same as event7.
