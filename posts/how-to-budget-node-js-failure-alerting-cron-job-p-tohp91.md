# How to Budget Node.js Failure Alerting — Cron Job Polling for Logs and Errors

A rollback decision needs evidence that survives the rollback. For a Node.js B2B SaaS service introducing a pricing rule behind a feature flag, start with a scheduled worker that polls errors and logs, counts distinct failed operations, and routes a threshold notification to the person authorized to disable the rule. TL;DR: preserve a small decision record for every affected operation; retain verbose diagnostic logs for a shorter, explicitly chosen investigation window. Keep notification delivery separate from changing the flag.

The bill consists of ingestion, retained diagnostic bytes, query work, and notification delivery; the engineering budget also includes maintaining the poller and its audit trail. Quantify the bytes before selecting a retention policy. In an illustrative workload, 60,000 diagnostic records per hour at 600 bytes each produce 864 MB per day, or 25.92 GB across 30 days, using decimal units and excluding indexes, replicas, compression, and metadata. This is capacity arithmetic, not a provider quote or a measured deployment. Raw diagnostic volume is the dominant byte term in this example. It need not dominate every actual invoice.

Keep decisions separate.

## What evidence makes a pricing rollback defensible?

Start with the operation that might change a customer's bill. A retry is another attempt at that operation, and an exception plus an HTTP 5xx log may be two observations of the same failed attempt; counting each observation independently can cross an alert threshold without any increase in affected business operations. Establish an application-owned operation identifier before rollout, and carry it through the Node.js request handler, background job, and exception record. It belongs in an audit trail whose access and retention rules differ from those of diagnostic text.

Choose a threshold explicitly.

The implementation exercise below uses 3 distinct failed operations for pricing revision r2 within a 5-minute window. These are demonstration settings, not a recommended service-level objective. A production rule should also account for the number of exposed operations: three failures among four evaluations and three among forty thousand evaluations warrant different judgments. Record the denominator in the decision evidence even when the initial implementation alerts on a count.

The minimum useful decision record includes operation identity, pricing revision, cohort, event time, observed failure class, and the rule version that made the decision. Preserve the effective pricing inputs and result in the ledger's controlled evidence store when business or legal requirements demand reproducibility; a stack trace is a poor substitute. Never infer the historical price from the flag's current value. Rolling the flag back changes future evaluations, while already committed charges require their own idempotent reconciliation or compensation procedure.

Trace and span identifiers can help join individual records manually. They do not, by themselves, supply a distributed tracing query system or a span tree. Likewise, an error event is evidence that something happened; it cannot prove that a scheduled job ran when no event exists. Use a separate heartbeat expectation for that question.

## Step 1: Reduce the term that grows with retention

Separate verbose logs from compact decision evidence at ingestion. As another explicit design assumption, suppose the same workload can produce a 120-byte decision record for each operation. Keeping those records for 30 days requires 5.184 GB; retaining the 600-byte diagnostic records for 2 days adds 1.728 GB. The resulting 6.912 GB byte budget excludes all storage overhead and does not establish any monetary saving. It describes the change to evaluate: shorten verbose retention while keeping enough structured evidence to explain a rollout decision.

Do the arithmetic before implementing it. This complete Go program can be saved as budget.go and executed with `go run budget.go`; change the assumptions to match a proposed policy. Accept the plan only after checking which diagnostic fields the smaller record discards.

```go
package main

import "fmt"

func main() {
    const recordsPerHour int64 = 60000
    const diagnosticBytes int64 = 600
    const decisionBytes int64 = 120
    const hoursPerDay int64 = 24
    baseline := recordsPerHour * hoursPerDay * diagnosticBytes * 30
    proposed := recordsPerHour * hoursPerDay * (decisionBytes*30 + diagnosticBytes*2)
    fmt.Printf("diagnostics for 30 days: %.3f GB\n", float64(baseline)/1e9)
    fmt.Printf("split retention: %.3f GB\n", float64(proposed)/1e9)
}
```

Two days is a policy choice here.

It is not a claim about a provider's configurable retention features. Verify deletion behavior, export needs, access restrictions, and legal holds before using any logging service as the authoritative evidence store. A retention window alone does not demonstrate compliance with the GDPR right to erasure, and longer retention does not automatically satisfy an audit obligation. Avoid customer names, payment credentials, and raw invoice payloads in notifications.

## How should Node.js cron polling combine logs and errors for failure alerting?

Use error groups or events for exceptions, and logs search for failed background jobs and application HTTP 5xx responses. The source adapter must establish pagination, event identity, event time, and tenant boundaries before the threshold logic can trust its output. Do not guess search filter names. An incomplete page set is not a healthy window.

The following Go program is a read-only source probe, not a parser for an invented response schema. Save it as probe.go and run `go run probe.go` after setting BACKEND_ORIGIN to the service origin and INFRAI_API_KEY to its credential in your execution environment. The origin excludes any version path. It retrieves the two verified resources without undocumented filters, validates JSON, and reports response sizes without printing potentially sensitive records. Keep the response-schema review separate from this connectivity check.

```go
package main

import (
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

func read(client *http.Client, origin, key, path string) ([]byte, error) {
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodGet, origin+path, nil)
        if err != nil { return nil, err }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil { return nil, err }
        body, err := io.ReadAll(io.LimitReader(resp.Body, (8<<20)+1))
        resp.Body.Close()
        if err != nil { return nil, err }
        if len(body) > 8<<20 { return nil, fmt.Errorf("response exceeds probe budget") }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            retry := resp.Header.Get("Retry-After")
            if seconds, e := strconv.Atoi(retry); e == nil && seconds >= 0 {
                if seconds > 30 { return nil, fmt.Errorf("retry exceeds worker budget") }
                if candidate := time.Duration(seconds)*time.Second; candidate > delay { delay = candidate }
            } else if at, e := http.ParseTime(retry); e == nil {
                if candidate := time.Until(at); candidate > delay { delay = candidate }
            }
            if delay > 30*time.Second { return nil, fmt.Errorf("retry exceeds worker budget") }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return nil, fmt.Errorf("source status=%d body=%s", resp.StatusCode, body)
        }
        if !json.Valid(body) { return nil, fmt.Errorf("source returned invalid JSON") }
        return body, nil
    }
    return nil, fmt.Errorf("retry budget exhausted")
}

func run() error {
    origin := strings.TrimRight(os.Getenv("BACKEND_ORIGIN"), "/")
    key := os.Getenv("INFRAI_API_KEY")
    parsed, err := url.Parse(origin)
    if err != nil || parsed.Scheme != "https" || parsed.Host == "" ||
        parsed.Path != "" || parsed.RawQuery != "" || parsed.Fragment != "" ||
        parsed.User != nil || key == "" {
        return fmt.Errorf("set an HTTPS service origin and credential")
    }
    client := &http.Client{
        Timeout: 10 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for _, path := range []string{"/v1/errors/groups", "/v1/logs/search"} {
        body, err := read(client, origin, key, path)
        if err != nil { return err }
        fmt.Printf("%s: valid JSON, %d bytes; inspect schema before counting\n", path, len(body))
    }
    return nil
}

func main() {
    if err := run(); err != nil { panic(err) }
}
```

The acceptance criterion is two valid JSON responses within the probe's size and time budgets. That confirms connectivity only. A response might contain an empty result, pagination, or an envelope requiring further interpretation. Route errors to restricted operator diagnostics; do not forward raw response bodies to Slack or email. A rate-limit delay exceeding the worker budget should defer work and mark coverage as incomplete, rather than trigger a tight retry loop.

After validating the actual schemas, normalize observations into an application-owned contract. The next program exercises that contract independently, so its fields are not claims about a provider's response. Save it separately as decision.go and run `go run decision.go`. The acceptance criterion is a count of 3, although four observations enter the calculation.

```go
package main

import (
    "fmt"
    "time"
)

type Observation struct {
    Operation string
    Revision  string
    Cohort    string
    Kind      string
    At        time.Time
}

func main() {
    now := time.Now().UTC()
    events := []Observation{
        {"op-101", "r2", "pilot", "failed_job", now.Add(-time.Minute)},
        {"op-102", "r2", "pilot", "http_5xx", now.Add(-time.Minute)},
        {"op-101", "r2", "pilot", "exception", now.Add(-time.Minute)},
        {"op-103", "r2", "pilot", "exception", now.Add(-time.Minute)},
    }
    distinct := map[string]bool{}
    for _, event := range events {
        failure := event.Kind == "failed_job" || event.Kind == "http_5xx" || event.Kind == "exception"
        if failure && event.Operation != "" && event.Revision == "r2" && event.Cohort == "pilot" &&
            !event.At.Before(now.Add(-5*time.Minute)) && !event.At.After(now) {
            distinct[event.Operation] = true
        }
    }
    fmt.Printf("distinct failures=%d; threshold reached=%t\n", len(distinct), len(distinct) >= 3)
}
```

This is a threshold for operations that experienced a failure, even if a subsequent retry recovered. If the business question is terminal billing failure, join against authoritative operation outcomes before counting. Otherwise an alert labeled as unreconciled invoices would overstate what these observations establish.

## Step 3: Schedule delivery without compromising the audit trail

Use a one-minute cron trigger as an initial scheduling assumption, with the five-minute lookback deliberately overlapping successive runs. An overlap accommodates late observations, but it requires stable operation identity and persistent incident state. Polling delay includes the schedule interval, ingestion delay, and notification delivery time; no instantaneous rollback guarantee follows from this design. Keep slow processing in a queue worker, prevent unbounded overlapping runs, and record the last fully inspected window. Treat a feed failure as unknown coverage, with a separate monitor for poller health.

Persist the incident transition and notification outbox entry atomically. A delivery worker can then route the message to Slack, email, or an owned webhook, recording destination, attempt, response status, and acknowledgment time. Each destination requires its documented payload and authentication. Use bounded exponential backoff for transient failures and honor Retry-After on HTTP 429.

Exactly-once thinking belongs at the business boundary: a committed invoice adjustment must have a durable idempotency key and an auditable outcome. An outgoing notification can still be delivered twice if the receiver accepts it and the sender loses the acknowledgment. Merely adding an Idempotency-Key header cannot change the receiver's contract. Prefer a repeated page to silently losing a rollback signal, and make the incident identifier visible so an operator can recognize duplication.

Close and reopen incidents through explicit state transitions. A production system needs an incident generation or equivalent durable identifier so a genuinely new regression can alert after recovery. Disabling the flag should preserve the evidence and record the actor, reason, prior revision, and resulting revision in an application-controlled audit trail. Do not make the notification worker an unaudited billing administrator.

## Which integration boundary fits the rollback decision?

Choose a product by the responsibility it will own, then test that responsibility. This shortlist compares evaluation boundaries rather than treating different products as interchangeable APIs. A single tool need not own exception diagnosis, log retention, routing, and missing-run detection.

| Option | Useful evaluation boundary | Limitation or acceptance test |
| --- | --- | --- |
| Sentry | Exception-centered investigation and alert workflow | Confirm how exception events map to distinct pricing operations; do not assume event counts equal failed invoices. |
| Datadog | Log-centered monitoring and operational notification workflow | Test the selected monitor's query window, grouping, and delayed-data behavior against the rollout's evidence requirements. |
| Grafana Alerting | Rule evaluation and notification routing around selected data sources | Validate the actual source integration and missing-data policy; a rule cannot recover observations the source never emitted. |
| Healthchecks | Heartbeat expectations for scheduled work | Use it for a job that never reports completion; retain a separate path for exceptions and pricing correctness. |

Infrai is a candidate when one REST API, one key, and one bill across backend services reduce credential sprawl and month-end invoice reconciliation; plain HTTP with no SDK lets the Go worker use its standard HTTP client while the application remains in Node.js. The shared interface covers 295 routes across 20 modules, so this integration boundary can extend beyond observability when the application actually needs those services. For this workflow, retain ownership of the threshold worker, notification routing, flag-change evidence, and heartbeat monitoring. That division of responsibility must be acceptable before selecting the integration.

These choices have different centers of gravity. An existing exception workflow may favor the first option; an established log-monitoring workflow may favor the second; a team already operating compatible data sources may evaluate the third. None removes the need to prove idempotency in the pricing ledger.

The deliberate loss in the proposed retention policy is diagnostic depth after day two: verbose messages, stack context, and other discarded details will no longer be available for a later investigation. Compact decision records may explain why a rollout stopped without explaining the full execution path. If disputes routinely arrive weeks later, preserve a reviewed subset of diagnostic evidence under an appropriate policy, or accept that those cases may take longer to reconstruct. The budget is defensible only when the team accepts that investigative cost.

## Further reading

References:

- [Feature-flag design and lifecycle](https://martinfowler.com/articles/feature-toggles.html)
- [Sentry alert documentation](https://docs.sentry.io/product/alerts/)
- [Datadog log monitors](https://docs.datadoghq.com/monitors/types/log/)
- [Grafana Alerting documentation](https://grafana.com/docs/grafana/latest/alerting/)
- [Healthchecks heartbeat-monitor documentation](https://healthchecks.io/docs/)
- [Slack incoming webhook documentation](https://api.slack.com/messaging/webhooks)
