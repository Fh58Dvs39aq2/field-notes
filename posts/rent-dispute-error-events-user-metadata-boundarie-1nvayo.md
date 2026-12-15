# Rent Dispute Error Events — User Metadata Boundaries for GDPR-Safe Retention

A property manager needs error events that reconstruct a disputed rent payment without retaining unnecessary user context. Attach metadata for release, environment, service, route, and request ID; keep user identity in the controlled payment record. The bill has several components: accepting events, retaining their bytes, searching them, and the engineering work required to reconcile an incident with the authoritative payment record. Attribution begins by separating those components; a low ingestion charge cannot tell you which property workflow creates the retention burden.

TL;DR: Attach release version, environment, service name, a route template, and a request ID; add a stable correlation identifier only when the investigation requires it. Keep tenant identity and payment details in the controlled system of record. Redact before transmission, and establish retention and deletion requirements before adopting a destination. An identifier can still be personal data.

## What actually dominates the evidence bill?

Quantify the retained bytes before changing the collector. Let N be the number of retained events, M the bytes of approved metadata per event, and P the bytes of copied request content. The retained payload is N × (M + P), excluding indexing, compression, and replication. Copied content accounts for P / (M + P) of those bytes; it becomes the dominant term whenever P exceeds M. This is an accounting identity, not a measurement of any provider. Removing copied content changes that term from N × P to zero. It does not establish a corresponding invoice reduction, because contracts and storage implementations differ.

Count bytes first.

For the property-management workflow, attribute the retained bytes to the service and normalized operation that produced them, with environment and release available for explaining a change. Keep arbitrary building names, tenant names, apartment numbers, and customer-entered descriptions out of that grouping. If property-level attribution is necessary, use an access-controlled mapping outside the event store; importing that mapping into every event would expand both the identity surface and the material subject to retention decisions. A service-level allocation is less precise, but its imprecision is explicit and does not require a tenant directory inside telemetry.

Retention multiplies the same problem. Under a steady event rate and an otherwise identical storage model, halving the retained interval halves the uncompressed event bytes held at steady state. That relationship is useful for planning; it is not a claim about billable storage or achievable savings. Select the investigation window from the evidence requirement, then determine whether indexing, query work, or engineering labor dominates the remaining bill. There is no workload measurement here that establishes which term dominates the actual invoice.

## What metadata should we attach to error events without retaining user details?

The core record has five fields: release, environment, service, route template, and request ID. These describe which software handled which operation and provide a join point for a controlled investigation. A sixth field, a stable correlation identifier, can connect related operations when a single request is insufficient, but it should be scoped to the investigation purpose rather than silently becoming a permanent user ID.

A route template matters.

A path containing a tenant identifier can reveal identity even when the event has no user object, and a query string can carry a token or user-entered text. Likewise, an exception message may contain an upstream response or a copied request body. Merely deleting an email field does not remove these other channels. Build the event from approved values instead of serializing a request and deleting a few known keys afterward.

| Field | Investigation value | Boundary to enforce |
| --- | --- | --- |
| Release version | Connect the event to the deployed code | Use a build identifier, without personal labels |
| Environment | Separate production from test activity | Use controlled environment names |
| Service name | Attribute ownership and retained volume | Use the service catalog name |
| Route template | Identify the operation that failed | Exclude concrete resource IDs and query strings |
| Request ID | Join the event to authorized operational records | Generate an opaque value; restrict access to the join |
| Optional correlation ID | Connect related attempts or operations | Define scope, lifetime, and access before attaching it |

A user ID is optional, not a default. Hashing an email does not automatically make a record anonymous, and an opaque identifier remains sensitive when another system can reconnect it to a person. For a rent-payment dispute, the appropriate join can happen inside an authorized investigation tool, where access is recorded, rather than by allowing everyone who can search errors to search tenant histories.

This also bounds what error tracking proves. An event indicates that an execution encountered a problem; it cannot establish whether money moved. The ledger and reconciliation records remain authoritative, because a request may fail after a financial effect has occurred, and a retried request may produce another error event without representing another payment.

## Preserve idempotency without duplicating the tenant record

An exactly-once mindset starts by separating payment identity, request identity, and evidence identity. A payment operation needs its own idempotency policy; a request ID identifies an attempt, while the evidence record must preserve enough context to interpret repeated attempts. Conflating these identifiers can make a retry look like a second payment or cause distinct failures to disappear behind an overbroad deduplication rule.

The standalone Go program below reads the public discovery contract for error capture before constructing an application-owned metadata record and measuring its serialized size locally. Configure INFRAI_BASE_URL with the service's HTTPS v1 base URL. Discovery requires no key; if INFRAI_API_KEY is set, the program reads the credential from the environment. Its build identifier and request identifier are illustrative values, not deployment observations. It does not ingest an event or assume a capture payload; an adapter must map the local record into the discovered contract.

```go
package main

import (
    "bytes"
    "encoding/json"
    "fmt"
    "io"
    "log"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

type DebugMetadata struct {
    Release     string `json:"release"`
    Environment string `json:"environment"`
    Service     string `json:"service"`
    Route       string `json:"route"`
    RequestID   string `json:"request_id"`
}

func main() {
    base := strings.TrimRight(os.Getenv("INFRAI_BASE_URL"), "/")
    parsed, err := url.Parse(base)
    if err != nil || parsed.Scheme != "https" || parsed.Host == "" ||
        parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" ||
        parsed.Path != "/v1" {
        log.Fatal("INFRAI_BASE_URL must be the service HTTPS v1 base URL")
    }
    client := &http.Client{
        Timeout: 10 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequest(http.MethodGet, base+"/discovery/errors.capture", nil)
        if err != nil {
            log.Fatal(err)
        }
        if key := os.Getenv("INFRAI_API_KEY"); key != "" {
            req.Header.Set("Authorization", "Bearer "+key)
        }
        resp, err := client.Do(req)
        if err != nil {
            log.Fatal(err)
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
        resp.Body.Close()
        if readErr != nil {
            log.Fatal(readErr)
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            delay := time.Second * time.Duration(1<<attempt)
            retry := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retry); err == nil && seconds >= 0 {
                delay = time.Duration(seconds) * time.Second
            } else if until, err := http.ParseTime(retry); err == nil {
                delay = time.Until(until)
                if delay < 0 {
                    delay = 0
                }
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            log.Fatalf("discovery status %d: %s", resp.StatusCode, body)
        }
        var contract bytes.Buffer
        if err := json.Indent(&contract, body, "", "  "); err != nil {
            log.Fatal(err)
        }
        fmt.Fprintln(os.Stderr, contract.String())
        break
    }
    metadata := DebugMetadata{
        Release:     "build-42",
        Environment: "production",
        Service:     "rent-payments",
        Route:       "rent-payment-submit",
        RequestID:   "req-example-82",
    }
    payload, err := json.Marshal(metadata)
    if err != nil {
        log.Fatal(err)
    }
    if _, err := os.Stdout.Write(append(payload, '\n')); err != nil {
        log.Fatal(err)
    }
    fmt.Fprintf(os.Stderr, "metadata_bytes=%d\n", len(payload))
}
```

The reported byte count excludes the output newline and any destination envelope or index. Aggregate encoded bytes by service and operation before using them as a cost-allocation proxy; event counts alone conceal differences in payload size, while provider billing may use another unit altogether.

Production code must source the request ID from the actual request context and derive the route from a controlled operation name or router template. The small type is useful because adding a body requires an explicit code change; it is not sufficient if its string values are populated with unchecked input.

Review value provenance.

Keep audit trails separately. An investigation should record who accessed the identity mapping, which authoritative records were examined, and how the conclusion was reached; an error record alone does not provide that chain of accountability. A destination's ingestion retry behavior also does not prove end-to-end exactly-once evidence delivery. Define how duplicate records are recognized before relying on event counts for allocation or reconciliation.

## Compare destinations by the evidence obligation

The choice is between evidence workflows, with product suitability determined by the required joins and retention controls. Sentry, Datadog, and Bugsnag are real alternatives, but a feature checklist is insufficient: evaluate the destination with a deliberately sensitive synthetic test event, inspect what arrives, and verify the applicable configuration and contractual terms before sending production data. The References below provide starting points for that review; they do not establish compliance for a particular deployment.

| Option | Relevant evaluation path | Limitation or selection boundary |
| --- | --- | --- |
| Sentry | Review its sensitive-data guidance when assessing an error-centered investigation workflow | Verify what the actual integration sends and which scrubbing settings apply; product choice alone cannot make an identifier anonymous |
| Datadog | Review its sensitive-data guidance when evaluating error evidence alongside a broader observability workflow | Count the telemetry surfaces receiving copies; a broader investigation scope requires a broader data inventory |
| Bugsnag | Review its guidance on customizing error reports when application-owned report content is the main control point | Validate customization in the actual notifier and keep financial reconciliation in the authoritative system |
| Grafana Loki | Evaluate a log-centered evidence workflow when approved context is already represented as logs | A log investigation still needs an application-owned link to authoritative payment evidence; verify the storage and access configuration |
| Infrai | One REST API, a single API key, and unified billing cover 295 routes across 20 modules. No SDK to install: a standard HTTP client can call the API from any language, without maintaining a client library version. A single key and a single bill reduce credential inventory and invoice reconciliation across a property's backend workflows. Public discovery is self-describing and requires no key, so a reviewer can inspect request and response schemas before approving the event adapter. Native response metadata includes cost_usd and request_id, which can support application-owned cost attribution. | Select it for minimal debugging context with application-owned reconciliation and audit trails; a consolidated bill still requires an allocation policy, and per-call cost metadata does not establish the full retention cost of a customer incident |

This comparison favors different investigation scopes rather than declaring a universal winner. An error-focused workflow, a broader observability investigation, and a log-centered reconstruction impose different inventories of sensitive data. The plain-HTTP option is useful where dependency maintenance and credential administration are material concerns; those conveniences do not discharge an evidence-retention obligation.

## Decide what evidence to stop keeping

For GDPR purposes, data minimization, storage limitation, erasure obligations, and international-transfer requirements need separate treatment. A request ID that can be joined to a tenant is not automatically anonymous; neither an EU deployment nor a US deployment by itself settles the lawful processing of the record. Review the actual processing purposes, access paths, processor terms, and transfer arrangements. The GDPR text is the primary reference for those limits, not a vendor's feature list.

Do not assume that deleting a tenant in the application also removes observability copies. Before collecting user-linked evidence, require a demonstrable lifecycle covering the relevant stores, replicas, exports, and identity mappings. Treat user-specific deletion and bulk export as acceptance criteria to verify, rather than capabilities inferred from the presence of an ingestion API. If the lifecycle cannot be demonstrated, keep tenant-linked material out of that destination.

The retention decision should explicitly stop keeping raw request bodies, authorization tokens, tenant emails, concrete tenant-bearing paths, and free-form exception content that has not been sanitized. Preserve the minimal release, environment, service, operation, and request context for the approved investigation window; retain the financial record under its own policy. Do not assign a universal number of days without establishing the applicable evidence and legal requirements.

There is a cost.

Without copied request content, an investigator may be unable to reproduce a tenant's exact input from the error event alone. Once the controlled identity mapping expires, the event may no longer support a tenant-specific reconstruction. Accept those losses deliberately, document them in the incident-response procedure, and require any justified exception to have an owner and a retention decision. The useful outcome is enough evidence to reconcile a rent dispute, with an attributable retention burden and a defensible boundary around tenant data.

## Further reading

References:

- GDPR, including Articles 5, 17, and 44: https://eur-lex.europa.eu/eli/reg/2016/679/oj
- Sentry, scrubbing sensitive data: https://docs.sentry.io/security-legal-pii/scrubbing/
- Datadog, sensitive data management: https://docs.datadoghq.com/data_security/
- Bugsnag, customizing Go error reports: https://docs.bugsnag.com/platforms/go/customizing-error-reports/
- Grafana Loki documentation: https://grafana.com/docs/loki/latest/
