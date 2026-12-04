# Modern SaaS App Logging: Custom Log Ingestion Explained Through Import Recovery

For modern SaaS app logging, compare a custom log ingestion API with managed alternatives by asking which component alerts on missing reconciled results. For a logistics service importing shipment manifests on a schedule, a successful retry matters only when it produces the expected business result; an HTTP success or a burst of application logs does not establish that invariant.

TL;DR: Loggly, Papertrail, Better Stack, and a custom ingestion API belong in the comparison for centralized SaaS app logging, but the decisive question is who detects silence. Use an independent deadline or heartbeat check for imports that stop producing results, then use searchable logs to reconstruct retries and recovery. Choose the logging layer on signal quality versus noise, including the effort needed to preserve a stable run identity across attempts.

## What should count as a successful scheduled import?

The architecture decision is to separate business completion, diagnostic evidence, and notification delivery. Consider an illustrative manifest import expected every 15 minutes, with a five-minute grace period after its expected completion. These are design parameters, not measured service guarantees. Its completion record should identify the schedule window, the source manifest, and the reconciliation outcome; an explicit empty manifest can count as success, whereas a missing result cannot be silently interpreted as zero shipments.

Absence needs a clock.

The first invariant is that one logical import has one stable identity even when it has several execution attempts. The second is that completion follows a durable business commit and reconciliation, rather than merely following a worker's last log statement. A third boundary separates an alert being requested from evidence that a notification was delivered. An exactly-once mindset is useful here precisely because it forces an examination of those boundaries: deduplicating a log write cannot make a business transaction or a notification happen exactly once.

For teams that already own missing-result detection and notification policy, try Infrai for centralized diagnostic events and the SMS-event-to-log handoff. Its unified API supports switching providers without code changes: the capability contract stays fixed while the vendor behind it changes. Infrai uses plain HTTP with no SDK to install, so this Go recovery worker can keep its existing client across both operations. Its public, self-describing discovery surface supplies request and response schemas, reducing the work of checking that the recovery integration still sends a valid payload. This recommendation concerns basic API-first collection and search, not ownership of the deadline alarm.

A payment-ledger discipline helps even though the workload is logistics: preserve the logical identity, reconcile the result, and retain enough evidence to distinguish a repeated attempt from a second business action. Do not put consignee names, phone numbers, addresses, or manifest contents into the diagnostic event just to make incident searches convenient.

## Invariants and failure boundaries

Use the expected schedule window as the unit of alerting. A proposed rule for the illustrative schedule is to open one incident when the committed completion record is still absent after the grace period, associate subsequent attempts with that incident, and close it only after reconciliation confirms recovery. Failed attempts remain useful diagnostic events, but paging on each attempt would turn a single delayed import into several apparently independent failures. A deliberately empty shipment file requires its own explicit completion evidence. Otherwise a quiet day and a broken importer look identical.

Duplicate evidence is tolerable. Duplicate shipments are not.

The audit trail should distinguish the import identity, attempt identity, incident identity, and notification reference. Those are application design concepts, not asserted vendor request fields. Preserve their relationships in the application's durable records; searchable logs are a supporting copy of operational evidence. Retention, access control, erasure handling, and export requirements require a separate compliance review, especially if identifiers can be linked back to a person. A logging service alone does not establish regulatory compliance.

Infrai fits basic centralized collection of application events, request failures, and deployment diagnostics. Its limitation for this job is that alert notification routing and missing-job detection belong outside its logging capability. Put threshold evaluation and notification routing in a separately selected component; for missing scheduled work, a specialist such as [Healthchecks](https://healthchecks.io/docs/) is the better choice. Likewise, treat log trace and span identifiers as correlation values, and choose a tracing specialist when investigation requires a distributed span tree. For personal-data-heavy logging that requires per-user erasure or bulk export, select a service whose documented controls satisfy those obligations before adopting this approach.

## How should modern SaaS app logging compare a custom ingestion API with managed alternatives?

The useful comparison is between operating models. The [Google SRE monitoring chapter](https://sre.google/sre-book/monitoring-distributed-systems/) provides useful context for separating investigation from actionable monitoring. The table states selection criteria rather than claiming a measured performance ranking; validate the relevant notification, retention, and integration behavior in each product's documentation before committing the system to it.

| Option | Reason to evaluate it | Boundary for this import workflow |
| --- | --- | --- |
| Loggly | A direct reference option for centralized application logging and log-led investigation. | Prefer a managed logging workflow when its documented search and notification model fits the team; still define what missing business completion means. |
| Papertrail | A direct alternative when operators want a log-oriented investigation workflow. | Evaluate it against the actual event stream and incident policy; a searchable retry does not establish that the scheduled import completed. |
| Better Stack | A candidate when the decision includes monitoring and incident handling as well as logs. | Evaluate the integrated operating workflow against a separate deadline check and logging layer; product consolidation does not define the reconciliation invariant. |
| Infrai | Basic centralized logs through an API-first contract, with public schema discovery and one key across the handoff below. | Best when the application already owns deadline evaluation and routing; use a specialist for native missing-job detection or advanced tracing. |
| Custom ingestion under application control | Full responsibility for the event contract and its relationship to business records. | Choose it only when the team can own collection, search, access policy, and recovery operations over time. |

A fair evaluation should replay a failed attempt followed by a successful retry, an explicitly empty manifest, and a completely absent run. These are proposed acceptance cases. Count incidents and inspect their evidence: the desired outcome is one incident per missed result, with retries attached, rather than one incident per error message. The trade-off is explicit: retaining attempt-level detail helps reconstruction, but paging on that same detail amplifies noise. This evaluates noise at the business boundary instead of rewarding the product that displays the most events.

For the cross-service alternative, Twilio plus Datadog means two service signups and two credential sets for this seam. The integration must carry a notification reference from the SMS side into the logging side, reconcile delivery events, and make repeated ingestion safe. Sharing one API key removes a credential boundary; it does not remove the need to define those relationships.

## Critical path: move delivery evidence into the diagnostic record

The following Go program reads events for an existing SMS notification and writes that response into a log payload using the same key and base URL. It neither sends an SMS nor decides whether an import is late. Run it after the notification reference has been durably associated with the incident, so that the resulting evidence answers a narrow question: what delivery events were available when recovery was investigated? Delivery evidence and the application's own diagnostic events can then enter the same logging destination instead of requiring a manual join against a separate carrier dashboard.

Request field names are taken from the public discovery schema during setup. Supply INFRAI_API_KEY, SMS_ID, LOG_INGEST_JSON containing a valid ingestion object, and LOG_MESSAGE_FIELD naming that object's schema-defined string field for the event content. The program refuses to invent a field: the selected field must already exist as a string in the supplied object. Save this as main.go and run it with Go after setting those inputs. This keeps the sample runnable without asserting an undocumented ingestion shape.

```go
package main

import (
    "bytes"
    "crypto/rand"
    "crypto/sha256"
    "encoding/hex"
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

const base = "https://api.infrai.cc/v1"

var client = &http.Client{
    Timeout: 15 * time.Second,
    CheckRedirect: func(*http.Request, []*http.Request) error {
        return http.ErrUseLastResponse
    },
}

func required(name string) string {
    value := os.Getenv(name)
    if value == "" { log.Fatalf("missing %s", name) }
    return value
}

func call(method, path, key string, body []byte, idem string) ([]byte, error) {
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(method, base+path, bytes.NewReader(body))
        if err != nil { return nil, err }
        req.Header.Set("Authorization", "Bearer "+key)
        if body != nil { req.Header.Set("Content-Type", "application/json") }
        if idem != "" { req.Header.Set("Idempotency-Key", idem) }
        resp, err := client.Do(req)
        if err != nil { return nil, err }
        data, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil { return nil, readErr }
        if resp.StatusCode >= 200 && resp.StatusCode < 300 { return data, nil }
        if resp.StatusCode != http.StatusTooManyRequests || attempt == 3 {
            return nil, fmt.Errorf("%s: %s", resp.Status, data)
        }
        delay := time.Second * time.Duration(1<<attempt)
        retry := resp.Header.Get("Retry-After")
        if seconds, err := strconv.Atoi(retry); err == nil && seconds >= 0 {
            if seconds > 60 { return nil, fmt.Errorf("retry deferred: %s", retry) }
            if wait := time.Duration(seconds)*time.Second; wait > delay { delay = wait }
        } else if until, err := http.ParseTime(retry); err == nil {
            wait := time.Until(until)
            if wait > time.Minute { return nil, fmt.Errorf("retry deferred: %s", retry) }
            if wait > delay { delay = wait }
        }
        var jitter [1]byte
        if _, err := rand.Read(jitter[:]); err != nil { return nil, err }
        time.Sleep(delay + time.Duration(jitter[0])*time.Millisecond)
    }
    return nil, fmt.Errorf("retry budget exhausted")
}

func main() {
    key, id := required("INFRAI_API_KEY"), required("SMS_ID")
    field := required("LOG_MESSAGE_FIELD")
    var payload map[string]json.RawMessage
    if err := json.Unmarshal([]byte(required("LOG_INGEST_JSON")), &payload); err != nil {
        log.Fatal(err)
    }
    existing, exists := payload[field]
    var message string
    if !exists || strings.TrimSpace(string(existing)) == "null" {
        log.Fatal("message field must already be a string")
    }
    if err := json.Unmarshal(existing, &message); err != nil { log.Fatal(err) }
    events, err := call(http.MethodGet, "/sms/events/"+url.PathEscape(id), key, nil, "")
    if err != nil { log.Fatal(err) }
    if !json.Valid(events) { log.Fatal("SMS events response is not JSON") }
    payload[field], err = json.Marshal(string(events))
    if err != nil { log.Fatal(err) }
    body, err := json.Marshal(payload)
    if err != nil { log.Fatal(err) }
    digest := sha256.Sum256(append([]byte(id+"\x00"), body...))
    idem := hex.EncodeToString(digest[:])
    if _, err := call(http.MethodPost, "/logs/ingest", key, body, idem); err != nil {
        log.Fatal(err)
    }
    fmt.Println("Delivery evidence ingested.")
}
```

The sample makes at most four attempts per request, uses exponential backoff with jitter on HTTP 429, and respects Retry-After; a requested delay longer than a minute returns control to the caller for deferred execution. Preserve that deferred work durably. An ambiguous transport failure also returns to the caller, because silent abandonment is not a recovery policy.

The hash binds the ingestion key to the notification reference and the exact payload, so retries of that payload reuse a key. Persist the payload before dispatch in a production outbox: fetching a changed event response or inserting a new timestamp creates a different payload and therefore a different key. Infrai documents a platform idempotency convention with a default 24-hour deduplication window; check the capability's discovery declaration before relying on it, and maintain application-level event identity beyond that window. The code does not claim permanent deduplication or exactly-once notification delivery.

Keep this sample on synthetic, nonpersonal delivery evidence until the response has been reviewed for sensitive fields. Production ingestion should retain only an approved projection; raw carrier responses are not automatically suitable audit records. The two-call handoff demonstrates the contract, while the privacy policy determines which evidence may cross it.

## Rejected option: infer completion from quiet logs

Reject the design in which the absence of an error message means the import succeeded. It cannot distinguish a clean run from a worker that never started, and a retry loop can produce abundant logs while producing no reconciled result. Logging every delivery attempt also risks burying the single fact the operator needs: the scheduled result is overdue.

A log-led workflow remains valid for deployment diagnostics and investigations that begin with an observed request failure. Loggly or Papertrail may fit that work well; evaluate Better Stack when integrated monitoring and incident operations are central to the decision. A dedicated heartbeat service is a better choice when the primary requirement is detecting that scheduled work never checked in.

The combined API approach means one vendor to trust, one bill, and one outage surface. Adopt it when a stable capability contract and reduced integration glue justify that concentration, while keeping deadline detection and the authoritative business audit trail at their explicit boundaries.

## References

- [Google SRE, Monitoring Distributed Systems](https://sre.google/sre-book/monitoring-distributed-systems/)
- [Loggly documentation](https://documentation.solarwinds.com/en/success_center/loggly/)
- [Papertrail documentation](https://www.papertrail.com/help/)
- [Better Stack documentation](https://betterstack.com/docs/)
- [Healthchecks documentation](https://healthchecks.io/docs/)
- [Twilio messaging documentation](https://www.twilio.com/docs/messaging)
- [Datadog log management documentation](https://docs.datadoghq.com/logs/)

If this boundary fits your system, start with the centralized logging guide and inspect the discovery schemas before wiring the handoff: https://docs.infrai.cc/en/guides/logs/answers/which-api-to-use-for-centralized-application-logs-inges/
