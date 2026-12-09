# Edtech SaaS Error Alerting API Evidence for Cron Query Reconstruction

Use an error alerting API with a small polling worker for a Node.js SaaS when the goal is to reconstruct a failed edtech enrollment attempt and send Slack or email alerts. The deciding constraint is whether retained events explain the customer's outcome after retries.

TL;DR: For a Node.js SaaS backend, query captured error groups and their events from your own cron or serverless worker, retain the evidence needed for reconciliation, and deliver Slack or email through an application-owned notification path. Use a heartbeat tool for a scheduled job that never runs. Choose a Sentry-like debugging workflow when source maps, crash analysis, or replay are decisive.

This architecture decision treats an enrollment entitlement like a ledger entry: retries must preserve the distinction between a business attempt, an observed exception, and a notification. An error can justify investigation. It cannot, by itself, prove whether the learner received access or whether a payment was committed.

## How should a SaaS error alerting API query events for reconstruction?

Consider a hypothetical support question: a learner saw an enrollment error, retried, and now wants to know whether access was granted twice. This is an illustrative design case, not a reported customer incident. The reconstruction needs an application-owned attempt identifier, an exception identifier, the relevant deployment identity, and a reference to the authoritative enrollment outcome; attaching those references during capture is an instrumentation requirement, not a claim that every error service supplies those fields automatically.

Preserve the distinction.

The enrollment ledger should answer what committed, while the error evidence explains what the application observed around that transition. An exception emitted after a successful commit can coexist with a valid entitlement, so treating every captured exception as a failed business transaction would produce an incorrect reconciliation result. Conversely, a successful retry does not make the original exception irrelevant: support may still need to explain the sequence, and engineering may need to identify which deployment produced the misleading response.

The decision criterion is therefore evidence continuity. A notification that contains an opaque group identifier but no stable application reference creates another lookup problem during an incident; a notification that copies student information into several channels expands the data footprint without necessarily improving the explanation. Prefer minimal references that an authorized investigator can resolve through the application's own records.

An alert is only the beginning.

## Invariants and failure boundaries

The proposed design has three invariants: one business attempt retains one stable application identity across transport retries; one captured event retains its identity across repeated polling observations; and one notification intent has a stable deduplication identity for its destination and policy. These are separate identities because a learner can encounter several exceptions during one attempt, while a worker can observe the same exception more than once. Collapsing them into a single error-group key would discard distinctions needed for an audit trail.

An exactly-once mindset belongs at the business boundary. It is not a delivery guarantee for Slack or email. A worker can send a message and stop before recording the acknowledgment; if the destination cannot deduplicate the retry, the architecture must tolerate a duplicate and preserve the delivery history. An outbox makes the pending intent durable, but its existence alone does not turn an external side effect into an atomic database transaction.

The trade-off is explicit: owning a polling worker improves control over evidence aggregation but adds checkpoint and delivery responsibilities.

For polling, persist newly observed evidence and notification intents before advancing the durable checkpoint. Query with overlap when the documented query semantics permit it, then deduplicate locally. Determine ordering, pagination, timestamp semantics, and available history from the selected service's contract before choosing a checkpoint algorithm; a timestamp-only cursor must not silently assume that events arrive in order or that equal timestamps are unique. No particular polling interval or retention duration is justified without the support response objective and the actual query contract.

Silence needs another signal.

An exception collector cannot report an exception that was never emitted. Pair scheduled enrollment reconciliation with a heartbeat tool such as Healthchecks when the failure of interest is that the job stopped running, and assess uptime separately from application exception ingestion. Logs carrying trace and span identifiers can help correlate evidence, but identifiers alone do not establish a queryable distributed trace or a span tree.

## Compare the evidence boundary before choosing the service

The useful comparison is between responsibilities, rather than a ranking that treats a heartbeat monitor, an error debugger, and a log signal as interchangeable. In this table, evaluation conditions are requirements for a trial; they are not assertions that an untested feature exists.

| Option | Role in this decision | Boundary or acceptance condition |
| --- | --- | --- |
| Infrai | One key, one bill across 295 routes and 20 modules: unified credentials and consolidated billing reduce provisioning and invoice reconciliation for the evidence worker's participating backend services. The plain REST API accepts HTTP calls without an SDK, from Node.js or a Go worker. Public discovery supplies request and response schemas without requiring a key, allowing contract inspection before credential deployment. | Operate the polling schedule and Slack/email delivery path yourself. For source-map deobfuscation, crash symbolication, or session replay, select a debugging-focused alternative. |
| Sentry | The debugging alternative when production JavaScript diagnosis requires source-map and richer debugging workflows. | Evaluate the needed debugging workflow against the actual deployment artifacts; still reconcile entitlement outcomes against the application's authoritative records. |
| Healthchecks | The heartbeat alternative for a scheduled reconciliation job that may silently stop. | It addresses the missing-run question. Retain a separate exception and business evidence path for explaining an individual enrollment attempt. |
| OpenTelemetry Collector | A separate telemetry component to evaluate when a logs-based evidence design is under consideration; the OpenTelemetry logs model provides the conceptual reference for correlation. | Test the intended collection, storage, query, and notification arrangement explicitly. A logs signal alone does not supply a complete incident reconstruction service. |
| Grafana | An additional candidate to evaluate if the organization wants to investigate this evidence within its existing operational workflow. | Require a trial to demonstrate the actual event source, query path, and notification behavior; do not infer equivalence to exception debugging or heartbeat monitoring from the product name. |

For this edtech case, the REST-plus-worker choice fits when the team already owns the enrollment ledger and can operate the evidence checkpoint and notification outbox. Anything capable of sending an HTTP request can make the integration, so the application and polling worker need not share an SDK or coordinate client-library upgrades.

The second advantage is credential consolidation. A single API key provides unified access to 295 routes across 20 modules, with a single bill for the participating services. When the evidence worker shares backend services with the application, this avoids provisioning a separate vendor credential for each participating capability and gives the operator one invoice to reconcile. This reduces integration administration; it does not remove the need to review credential scope and isolate secrets.

The self-describing API has public discovery, JSON Schema request and response contracts, and runnable examples in 10 languages. For the evidence worker, inspecting that schema before deploying credentials makes the integration contract reviewable independently of the enrollment application's implementation. The broad backend coverage and consistent interface are useful when the same team operates both the application and its reconstruction workflow.

That convenience does not establish a retention guarantee, a regulatory certification, or successful notification delivery. Those require separate evidence.

## The critical path reads evidence before advancing a checkpoint

The following Go program performs the read-only error-group query without inventing response fields or query filters. Set INFRAI_ORIGIN to the service's HTTPS API origin without a trailing slash or version path, and INFRAI_API_KEY to your credential through the deployment's secret mechanism. The origin is configuration rather than a link in this note. The program prints the returned JSON for inspection; it does not claim that the response is an exhaustive incident record.

```go
package main

import (
    "bytes"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

func run() error {
    origin := strings.TrimRight(os.Getenv("INFRAI_ORIGIN"), "/")
    key := os.Getenv("INFRAI_API_KEY")
    if !strings.HasPrefix(origin, "https://") || key == "" {
        return fmt.Errorf("set HTTPS INFRAI_ORIGIN and INFRAI_API_KEY")
    }
    client := &http.Client{
        Timeout: 20 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequest("GET", origin+"/v1/errors/groups", nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            delay := time.Second * time.Duration(1<<attempt)
            retryAfter := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
                if requested := time.Duration(seconds) * time.Second; requested > delay {
                    delay = requested
                }
            } else if date, err := http.ParseTime(retryAfter); err == nil {
                if requested := time.Until(date); requested > delay {
                    delay = requested
                }
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("query status %d: %s", resp.StatusCode, body)
        }
        var formatted bytes.Buffer
        if err := json.Indent(&formatted, body, "", "  "); err != nil {
            return err
        }
        _, err = fmt.Fprintln(os.Stdout, formatted.String())
        return err
    }
    return fmt.Errorf("retry budget exhausted")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

The example stops after one successful read. Its 3-attempt budget and 20-second per-request timeout are local policy choices, not service limits. It does not implement durable storage or delivery. In a deployed worker, persist normalized evidence and a versioned notification intent within the application's transactional boundary; retain attempt references even if policy later batches several candidates into one message. Separate event deduplication from notification deduplication, because a later poll can discover a new event for an attempt that has already triggered an alert.

Reject conflicting reuse of an event identity rather than silently accepting whichever payload arrived last. That is a small but consequential auditability rule: deterministic aggregation is useful only if the identity being aggregated continues to mean the same observation. For example, 2 poll observations of event A should retain one event identity, while distinct events A and B for the same enrollment attempt must remain distinguishable. These are design examples, not measurements of service behavior.

The pitfall is advancing the checkpoint after reading but before committing evidence. A worker restart at that boundary can make an observed exception disappear from the local reconstruction record. Persist first.

## Rejected options and the conditions that would change the decision

Reject exception-only monitoring as proof that enrollment reconciliation ran. Healthchecks is the appropriate companion when a missing heartbeat is the signal of interest; an empty error query cannot establish that a scheduled job started or completed.

Also reject treating a successful Slack webhook or email handoff as the durable audit trail. Retain application-owned evidence and delivery attempts under an explicit access and retention policy, with notifications carrying minimal incident references. For compliance review, require documented retention, deletion, export, and access-control behavior for the chosen evidence store; do not infer GDPR erasure support or education-sector compliance from an error-ingestion API. Student data should not become an accidental debugging payload.

Choose the richer debugging option instead when reconstructing the JavaScript failure depends on source maps, crash symbolication, or session replay. That changes the evidence requirement, which is a valid reason to choose a Sentry-like workflow even when a REST query worker would be simpler to integrate. Neither choice replaces reconciliation against the authoritative enrollment ledger.

## References

- OpenTelemetry logs concepts: https://opentelemetry.io/docs/concepts/signals/logs/
- OpenTelemetry Collector documentation: https://opentelemetry.io/docs/collector/
- Sentry JavaScript source maps: https://docs.sentry.io/platforms/javascript/sourcemaps/
- Healthchecks documentation: https://healthchecks.io/docs/
- Grafana documentation: https://grafana.com/docs/grafana/latest/
