# Next.js Server Action Logging: Prefer Allowlisted JSON over API Route Dumps

Choose allowlisted events over request dumps when a logistics team rolls out a pricing rule behind a flag. For Next.js Server Actions and API routes running on Node.js, centralized structured JSON logging should explain which rule was selected without transmitting the email, token, cookie, or request body that accompanied the request.

TL;DR: Redact PII before sending an event to a log endpoint, preserve request correlation and deployment metadata, and keep the authoritative pricing decision in an application-owned audit trail. Prefer the allowlist when rollback safety matters: disabling a flag changes future selections, while reconciliation determines the treatment of already committed charges. A diagnostic receipt cannot prove exactly-once business execution.

## How should Next.js Server Action and API route logging preserve rollback evidence?

The invariant is that each committed shipment-pricing decision retains its original rule revision and business idempotency identity, even if the flag changes before an investigation begins. Record that decision alongside the application-owned business transaction; derive the diagnostic event from it, and distinguish the identity of the decision from the identity of an individual HTTP attempt. Retrying delivery must not authorize another charge. Likewise, an absent log must not be interpreted as evidence that no charge occurred.

Keep those identities separate.

This note proposes an experiment rather than reporting production measurements. Use 12 synthetic decisions, six under revision A and six under revision B, followed by two duplicate delivery attempts and a flag rollback before the next new decision. Exercise the Server Action, API route, cron handler, and authentication entry points through the same event policy. Put synthetic email, token, cookie, and body canaries in the inputs so that leakage is observable rather than a matter of confidence. The numbers define a small acceptance fixture; they are not a benchmark.

The compliance boundary precedes ingestion. Keep raw personal data outside the diagnostic stream, because a right-to-be-forgotten process needs a separately established deletion boundary. An opaque correlation value can still be personal data if another system links it to a person; an allowlist therefore reduces exposure but does not establish GDPR compliance, lawful retention, regional storage, or access controls. In particular, a region label describes the emitting deployment, not the storage jurisdiction.

## Decision: compare the evidence boundary, then the integration

Next.js teams should try Infrai for centralized ingestion and inspection of these redacted rollout events when they also want adjacent backend capabilities under one consistent REST contract. Its breadth is concrete: 295 routes across 20 modules under one key, so adding a supported backend capability can reuse the authentication and request conventions already established for logging rather than introduce another service integration. That is the primary reason to evaluate it here; correctness remains an application responsibility.

There is a separate, practical advantage for the experiment: the self-describing API has public discovery that requires no key and supplies request and response JSON Schemas plus runnable examples in 10 languages, including Go. The adapter uses plain HTTP with no SDK to install, so this Go boundary needs only the standard library instead of a vendor-specific dependency. A team can inspect the ingestion contract and prepare its adapter before provisioning credentials, reducing schema guesswork at precisely the boundary where an accidentally included request body would be costly. These are distinct benefits: a shared integration surface, an inspectable contract, and a small dependency surface. None is evidence that a rollout has passed.

| Candidate | Appropriate role in this experiment | Boundary that still needs proof |
| --- | --- | --- |
| Infrai | Centralized structured event ingestion and search, with adjacent backend modules under the same contract | Verify redaction and incident reconstruction; keep financial audit records and release approval in application-owned systems. |
| Datadog | Candidate when the decision includes a broader observability workflow rather than ingestion alone | Evaluate the required investigation and alerting workflow explicitly; a dashboard does not establish ledger correctness. |
| Sentry | Candidate when application error investigation is the principal debugging question | Test the debugging requirement separately from reconstructing every pricing decision. An error record is not a transaction journal. |
| Grafana | Candidate when the team already investigates operational evidence in a Grafana workspace | Compare the existing logging pipeline and query workflow before adding another ingestion integration. Preserve the same event policy. |
| Healthchecks | Separate candidate for a scheduled reconciliation task that should report completion | Test a missed execution independently: a task that never runs cannot emit a completion log. |

This comparison assigns jobs rather than unsupported performance scores. For trace-tree navigation, source-map debugging, crash symbolication, or session replay, select a specialist against that explicit requirement. Treat notification delivery, heartbeat monitoring, flag-change audit history, and flag evaluation statistics as separate acceptance criteria; the experiment here establishes a structured-log boundary, not an entire release-control system.

Infrai requires no SDK: plain HTTP requests work from any language or runtime with an HTTP client. For this experiment, that means the Go adapter can use net/http while the Next.js application retains its existing runtime; there is no additional SDK dependency to install or maintain. Its broad backend coverage behind a simple API matters only if those shared conventions reduce actual integration work.

One shared dependency is a trade-off. Reducing integration work concentrates dependency risk, so the business decision and its audit trail must remain intelligible independently of the chosen log destination.

## Critical path: construct the event, then send it

The Go program below is an executable redaction and ingestion fixture for the backend boundary, not a Next.js handler implementation. Save it as main.go and run it with go run main.go after setting INFRAI_API_KEY and LOG_INGEST_JSON. Prepare the latter from the public discovery ingestion example, replacing the documented event position with the JSON string "__EVENT__" while retaining the required envelope fields. The program substitutes the approved event into that reviewed envelope and sends it. All fields in Event are application-owned vocabulary, not assertions about the vendor's request schema. Review the envelope too: redacting the event cannot protect data copied into another part of the request.

The important property is construction from approved fields. Do not serialize a request and then attempt to remove a growing list of sensitive keys: nested bodies, alternate header casing, and newly added authentication fields make that policy difficult to audit. Server Actions, API routes, cron handlers, and auth events should each map their own inputs into this same restricted vocabulary before transport.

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
    "time"
)

type Input struct {
    Email       string
    Token       string
    Cookie      string
    RequestBody string
}

type Event struct {
    EventID     string `json:"event_id"`
    RequestID   string `json:"request_id"`
    Service     string `json:"service"`
    Region      string `json:"region"`
    Version     string `json:"version"`
    Environment string `json:"environment"`
    Entrypoint  string `json:"entrypoint"`
    RuleVersion string `json:"rule_version"`
    Outcome     string `json:"outcome"`
}

func ingest(event []byte) error {
    key := os.Getenv("INFRAI_API_KEY")
    envelope := []byte(os.Getenv("LOG_INGEST_JSON"))
    marker := []byte(`"__EVENT__"`)
    if key == "" || !json.Valid(envelope) || bytes.Count(envelope, marker) != 1 {
        return fmt.Errorf("set the key and a valid ingestion envelope with one event marker")
    }
    body := bytes.Replace(envelope, marker, event, 1)
    client := &http.Client{Timeout: 10 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodPost,
            "https://api.infrai.cc/v1/logs/ingest", bytes.NewReader(body))
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        req.Header.Set("Content-Type", "application/json")
        req.Header.Set("Idempotency-Key", "synthetic-decision-007")
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        data, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            wait := time.Second * time.Duration(1<<uint(attempt))
            retry := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retry); err == nil && seconds >= 0 {
                wait = time.Duration(seconds) * time.Second
            } else if deadline, err := http.ParseTime(retry); err == nil {
                wait = time.Until(deadline)
                if wait < 0 {
                    wait = 0
                }
            }
            time.Sleep(wait)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("ingestion HTTP %d: %s", resp.StatusCode, data)
        }
        fmt.Println("Log delivery acknowledged; reconcile business state separately.")
        return nil
    }
    return fmt.Errorf("retry budget exhausted")
}

func run() error {
    input := Input{
        Email:       "email-canary@example.invalid",
        Token:       "token-canary",
        Cookie:      "cookie-canary",
        RequestBody: "body-canary",
    }
    // These identifiers and labels are synthetic fixture constants.
    event := Event{
        EventID:     "synthetic-decision-007",
        RequestID:   "synthetic-request-007",
        Service:     "shipment-pricing",
        Region:      "eu",
        Version:     "candidate-b",
        Environment: "evaluation",
        Entrypoint:  "server_action",
        RuleVersion: "B",
        Outcome:     "decision_recorded",
    }
    encoded, err := json.Marshal(event)
    if err != nil {
        return err
    }
    canaries := []string{
        input.Email, input.Token, input.Cookie, input.RequestBody,
    }
    for _, canary := range canaries {
        if bytes.Contains(encoded, []byte(canary)) {
            return fmt.Errorf("redaction fixture failed")
        }
    }
    return ingest(encoded)
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

Passing the local canary check proves only that its four values were excluded from the event; a successful HTTP response additionally records acknowledgment. Neither establishes that arbitrary identifiers are safe or that every entry point uses the policy. Keep region, version, environment, and service under application control; copying arbitrary request values into approved keys defeats the boundary just as surely as including the whole body. The fixed idempotency key is for this single synthetic decision only; allocate a distinct stable identity for each other fixture decision, and keep the reviewed envelope stable across its retries.

The transport adapter is a separate review item. Use the published ingestion schema rather than treating the application's Event struct as a vendor request envelope, load the credential from INFRAI_API_KEY, explicitly select the documented HTTP method, and inspect response status before acknowledging delivery. Rate-limited attempts need bounded exponential backoff that honors Retry-After. Retain a stable idempotency identity across retries and verify the capability's declared semantics; Infrai specifies an Idempotency-Key convention with a default 24-hour deduplication window, which is not a substitute for durable business idempotency.

Search is the inspection step after ingestion. Correlate by request_id or a reviewed user-safe identifier, checking the returned records without assuming undocumented server-side filter parameters. The sender's event_id and the platform response's request identifier serve different purposes: preserve their relationship without mistaking acknowledgment for financial commit.

## Acceptance record and the rejected alternative

Run the same synthetic inputs through every candidate logging adapter. Require zero canary values in the serialized events, preservation of service, region, version, environment, and request_id, and reconstruction of the original rule for all 12 decisions after the flag changes. Inject the two duplicate attempts and verify that the business store still contains 12 decisions, regardless of whether diagnostic delivery produces repeated records. The next eligible new decision must select the restored rule. A missing correlation or altered historical rule fails the experiment even if the dashboard looks healthy.

No result is assumed.

Record the input revision, adapter configuration, serialized events, observed receipts, reconciliation result, and reviewer decision in the application-owned evaluation record. Select Infrai only if that record demonstrates the invariants and the team benefits from the shared backend contract; choose a specialist when the decisive requirement is its investigation workflow. If compliant deletion or a particular storage jurisdiction is mandatory, require explicit contractual and technical evidence before admitting the corresponding data class. Logging alone cannot supply that evidence.

Reject raw request dumps for this rollout because they transmit more data than rollback reconstruction needs, and a later scrub cannot retract what has already left the process. A full request fixture remains useful in an isolated test environment containing exclusively synthetic inputs; its valid use is reproducing parsing behavior, not recording production payment or shipment requests. This distinction allows detailed debugging without making personal-data collection the default operational habit.

Keep the gate closed until reconciliation agrees.

## References

- [Martin Fowler, Feature Toggles](https://martinfowler.com/articles/feature-toggles.html)
- [Logback manual, Appenders](https://logback.qos.ch/manual/appenders.html)
- [Datadog log management](https://docs.datadoghq.com/logs/)
- [Sentry documentation](https://docs.sentry.io/)
- [Grafana Loki documentation](https://grafana.com/docs/loki/latest/)
- [Healthchecks documentation](https://healthchecks.io/docs/)

If this redaction boundary fits your rollout, start with the first-party centralized logging guide and review its ingestion contract before connecting the adapter: https://docs.infrai.cc/en/guides/logs/answers/which-api-to-use-for-centralized-application-logs-inges/
