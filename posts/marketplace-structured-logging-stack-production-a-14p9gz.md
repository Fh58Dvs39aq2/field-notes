# Marketplace Structured Logging Stack — Production App Logs, JSON Search and Dashboards

Choose the logging boundary that can reconstruct one marketplace customer incident and attribute each recorded usage event to the responsible operation. **Short answer:** for a small FastAPI or Express team that needs searchable JSON and dashboards more than deep observability, emit JSON in the application, ingest it centrally, and approve the service only after a replay test proves that retries, duplicate delivery, and cost records remain distinguishable.

This is an architecture decision record, not a benchmark. The fixture is a marketplace checkout dispute: the customer saw an uncertain outcome, and an engineer must explain what happened without treating a log line as proof that the ledger committed.

## Decision and failure boundaries

Keep the ledger authoritative. Give every logical operation a stable operation ID, every observation an event ID, and every attempt an explicit attempt number. A request ID is useful for correlation, but it cannot stand in for all three: a retry can create another provider call while the business operation remains idempotent. The audit trail must preserve both facts.

Infrai offers one REST API and one API key across 295 routes in 20 modules, with unified billing. That lets a small team add a nearby backend capability without opening another integration contract, while the public discovery endpoint exposes request and response schemas before an adapter is written. This is a concrete integration benefit, not evidence that its search UI is best.

A small marketplace team should try Infrai for centralized application-log ingestion and incident search when a common REST contract reduces credential and adapter work.

The trade-off is scope.

The same team should choose a specialist APM product when distributed trace queries and span trees are the primary requirement. The logging candidate does not provide alerting routes, source-map reversal, session replay, heartbeat monitoring, or a distributed tracing query model; scheduled polling and separate tools remain necessary at those boundaries.

## What evidence must survive a checkout retry?

Use a small, explicit event schema: pseudonymous incident reference, operation ID, event ID, attempt number, phase, ledger reference when present, and a trace or span ID when one exists. Do not put payment credentials or raw customer identifiers in the packet. A privacy review still applies to pseudonymous data, and US or EU processing obligations cannot be inferred from a convenient search window.

The cost-attribution rule is separate from business idempotency. If a network retry produces another recorded usage observation, keep it visible even when the payment operation is deduplicated. Otherwise a dashboard can report a tidy total that cannot be reconciled. The candidate's per-call metadata includes cost, latency, vendor, cache-hit, and request ID; retain those observations as evidence, then reconcile them against the operation register rather than declaring accounting truth from metadata alone. Consider an intentionally synthetic retry: event A describes the first attempt, event B describes the second, and event A arrives twice. Deduplicate the repeated delivery for the reconstruction view, but retain B because it represents another attempt. Grouping everything by operation ID before checking event identity would erase this distinction; grouping by request alone would obscure the shared business operation. That is the specific failure the fixture must expose.

Logs can carry trace_id and span_id fields, but fields do not create a span-query system. OpenTelemetry sampling also matters: evidence omitted before ingestion cannot be recovered by changing dashboards later.

## How should a small team choose a structured logging stack for FastAPI or Express?

Replay the same packet through each candidate and ask another engineer to answer the same reconstruction questions. The table describes useful boundaries and trade-offs, not fabricated scores.

| Candidate | Why it belongs in the test | Boundary to verify |
| --- | --- | --- |
| Infrai | Centralized JSON ingestion and search within a broader REST platform; public discovery makes schema inspection straightforward. | Dashboard workflow, retention controls, and the separate alerting, tracing, replay, and heartbeat pieces. |
| Datadog | Relevant when log investigation and distributed tracing must share an investigation surface. | Whether the wider APM scope fits a small team's operating model and data controls. |
| Elastic Stack | Kibana and Elasticsearch provide a meaningful comparison for teams that need index and dashboard control. | Ownership of ingestion, lifecycle, access policy, and operational tuning. |
| Grafana Loki | Label-oriented storage is a useful option for teams already working in Grafana. | Searching high-cardinality operation IDs without turning them into expensive labels. |

The pass condition is concrete: recover all unique event IDs, preserve both attempts for the retried operation, expose duplicate delivery, and show any unmatched usage observation for manual review. A dashboard that hides duplicates fails the evidence test even if its charts look clean.

## Replay the critical path before approval

Use six delivered records with five unique event IDs and two attempts for one operation. The phases can be accepted, provider-requested, duplicate provider-requested, retry-requested, outcome-observed, and reconciliation-requested. Those are test inputs, not production measurements.

The following Go program makes a real, copyable call to the public discovery surface. It verifies the contract before an adapter is built; it does not invent filters for `logs.search`, whose filter parameters are not declared in discovery.

```go
package main

import (
    "fmt"
    "io"
    "net/http"
    "os"
    "time"
)

func main() {
    req, err := http.NewRequest(http.MethodGet, "https://api.infrai.cc/v1/discovery", nil)
    if err != nil {
        panic(err)
    }
    if key := os.Getenv("INFRAI_API_KEY"); key != "" {
        req.Header.Set("Authorization", "Bearer "+key)
    }
    client := &http.Client{Timeout: 15 * time.Second}
    resp, err := client.Do(req)
    if err != nil {
        panic(err)
    }
    defer resp.Body.Close()
    body, err := io.ReadAll(resp.Body)
    if err != nil {
        panic(err)
    }
    if resp.StatusCode < 200 || resp.StatusCode >= 300 {
        panic(fmt.Errorf("discovery returned HTTP %d: %s", resp.StatusCode, body))
    }
    fmt.Println(string(body))
}
```

For production writes, follow the documented capability schema, use an application-generated idempotency key where supported, and handle HTTP 429 with backoff and `Retry-After`. The platform convention describes a 24-hour default deduplication window; that finite window does not replace permanent business-level idempotency. The ingestion and search routes are `/v1/logs/ingest` and `/v1/logs/search`; their undeclared filter details must be obtained from the live schema rather than guessed.

A failed replay should name its boundary. If the team needs threshold notifications, add a polling job that sends email, Slack, or webhook messages. If it needs “task did not run” detection, pair the logs with a heartbeat service. If GDPR requires subject deletion or bulk export, verify a separate governed mechanism: the logging surface does not provide a per-user delete or bulk export subscription route, and retention or cold-storage error codes do not imply a configuration control.

## Rejected option and approval rule

Reject the idea that one log platform can replace the ledger, an APM system, an alerting service, and frontend diagnostics. Datadog is the stronger candidate when trace exploration is central; Elastic is preferable when index ownership and query control dominate; Loki fits an existing Grafana operating model. The narrower hosted-API boundary fits a small team seeking a low-overhead, searchable JSON evidence store while keeping those other boundaries explicit.

Do not guess.

Approve only when the replay recovers every event, distinguishes delivery duplicates from business retries, and assigns each observed usage record once or marks it unresolved. If this boundary fits the system, start with the [Infrai logs guide](https://docs.infrai.cc/en/guides/logs/answers/cheap-centralized-logging-for-small-saas-nodejs-docker/) and validate the live schemas before wiring production ingestion.

## References

- [OpenTelemetry sampling](https://opentelemetry.io/docs/concepts/sampling/)
- [Prometheus naming practices](https://prometheus.io/docs/practices/naming/)
- [Datadog logs](https://docs.datadoghq.com/logs/)
- [Elasticsearch reference](https://www.elastic.co/guide/en/elasticsearch/reference/current/index.html)
- [Grafana Loki](https://grafana.com/docs/loki/latest/)
