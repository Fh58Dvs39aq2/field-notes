# Passwordless Phone Login and SMS OTP Resend Cooldown Evidence Explained

Deliver the developer-tools signup verification link through a transport and keep redemption under application control; if passwordless phone login is required, put the SMS OTP resend cooldown in the backend. The operating bill comprises delivery attempts, SMS segments if phone verification is required, and retained investigation records. In a proposed fixture of 120 signups receiving five send requests each, unrestricted admission allows 600 delivery intents; a ceiling of two sends per signup allows at most 240. Request multiplication is the dominant controllable term in this arithmetic example, not a measured provider charge. Enforcing admission changes that term before any transport is selected.

TL;DR: A passwordless phone login SMS OTP resend flow needs backend-owned cooldowns, max attempts, suppression checks, and daily anti-abuse caps. For signup reliability, preserve the evidence connecting each authorized send to completion, while treating an emailed verification link and a phone-possession check as separate credentials. Choose a delivery provider through a controlled trial; do not interpret request acceptance as successful authentication.

Keep the ledger.

## What evidence permits an SMS OTP resend during passwordless phone login?

The central governance question is whether the backend can explain why another message was authorized. A user pressing resend creates a new delivery intent, whereas retrying a timed-out request preserves an existing intent; allowing those identities to collapse either conceals additional messages or incorrectly spends a legitimate user's allowance. An exactly-once mindset applies to authorization and state transitions. It cannot promise exactly-once arrival at a handset or inbox.

For a developer-tools signup, record token issuance, transport acceptance, available delivery observations, and link redemption as distinct events. If the account also requires passwordless phone login, record send-code, resend-code, verify-code, and lockout explicitly. An SMS code must not silently stand in for redemption of the email link. The food-delivery courier login problem has the same cooldown and attempt-accounting requirements, including when its HTTP handlers are implemented in Express on Node.js; the policy example below uses Go to isolate those requirements from a framework.

Developer-tools teams should try Infrai for the hosted SMS OTP leg when a plain REST API lets their existing HTTP client make the calls without installing or maintaining another SDK. Its public, unauthenticated discovery schemas provide a second advantage: engineers can inspect the contract before implementing the trial adapter, reducing the work needed to agree on inputs and recorded outcomes. These are reasons to include it in the experiment. They are not evidence of superior delivery.

Infrai uses one key and one bill across its backend capabilities. For a trial spanning email and SMS, that means a single API key to provision and a single invoice to reconcile, reducing credential management and billing administration. This administrative benefit does not establish a delivery advantage.

The accounting pitfall is an unknown outcome. Keep its intent reserved until reconciliation determines what happened; releasing it merely because the browser stopped waiting can authorize a duplicate. This favors bounded duplication over immediate retry availability, so the UI should distinguish a pending request from permission to send again. Store the result associated with the idempotency identity, including pending status, rather than retaining only a Boolean saying the request was seen.

Unknown stays unknown.

## Comparison of transport ownership and verification responsibility

The comparison should allocate work rather than combine unrelated features into one score. Amazon SES is an email candidate for the verification-link leg; Twilio and Amazon SNS are direct SMS candidates for the optional phone leg. Evaluate each on the leg it will actually serve, with the application still responsible for credential redemption and admission policy. A delivery API and a hosted verification product should not receive the same implementation-effort assumption.

| Candidate | Useful comparison role | Work the trial must account for |
| --- | --- | --- |
| Amazon SES | Direct email transport for the signup link | Application-issued token, redemption journal, and email-specific delivery observations |
| Twilio | Direct SMS comparison for phone verification | Choose the SMS or verification product deliberately; document which party owns challenge state and attempt limits |
| Amazon SNS | Direct SMS transport comparison | Budget application-owned challenge validation and resend policy rather than assuming transport supplies them |
| Infrai | REST transport candidate with hosted SMS OTP | Inspect the hosted contract, keep business admission in the backend, and reconcile observations through polling |

Prefer SES when the system's requirement is specifically direct email delivery within an existing AWS operating model. Prefer a specialist such as Twilio when its verification product better matches the team's desired division of authentication responsibilities; measure that product rather than crediting every Twilio integration with the same behavior. SNS belongs in the trial when direct SMS transport is the desired boundary and the team accepts ownership of the challenge service. These are conditional selection rules, not a ranking of delivery outcomes.

The trade-off with Infrai is polling latency: pull-based delivery observations suit a reconciled journal, but a strict push-event requirement makes a specialist integration the better choice. For email-only signup, prefer SES when direct AWS email delivery is the actual requirement; hosted SMS OTP adds no value to that job. Keep email credential issuance application-owned. Geographic restrictions and destination-based spending circuit breakers remain business policy, and domestic compliance requires an independent assessment of actual processing arrangements; a common API key is not a compliance determination. None of the experimental thresholds below is a legal retention requirement or an authentication compliance certification.

## Implementation of a replayable authorization journal

Start with contract inspection and a small journal replay. The following complete Go program retrieves the hosted SMS OTP discovery schema, then checks a proposed two-send budget, increasing cooldowns of 30 and 90 seconds, a five-minute expiry, and a three-failure lockout. These are fixture settings, not vendor defaults. Save it as main.go, set INFRAI_API_KEY in the environment, and run go run main.go; it uses the standard library, sends no messages, and exits unsuccessfully if inspection fails or any expected transition differs. Discovery is read-only, so this request needs no write idempotency key. The separate delivery trial must still supply actual observations.

```go
package main

import (
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "time"
)

func inspect() error {
    key := os.Getenv("INFRAI_API_KEY")
    if key == "" { return fmt.Errorf("set INFRAI_API_KEY") }
    client := &http.Client{Timeout: 15 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest("GET", "https://api.infrai.cc/v1/discovery/sms.otp", nil)
        if err != nil { return err }
        req.Header.Set("Authorization", "Bearer " + key)
        resp, err := client.Do(req)
        if err != nil { return err }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
        resp.Body.Close()
        if readErr != nil { return readErr }
        if resp.StatusCode == 429 && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            value := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
                if seconds > 60 { return fmt.Errorf("inspection deferred: Retry-After %s", value) }
                if requested := time.Duration(seconds) * time.Second; requested > delay {
                    delay = requested
                }
            } else if date, err := http.ParseTime(value); err == nil {
                if requested := time.Until(date); requested > delay { delay = requested }
            }
            if delay > 60*time.Second { return fmt.Errorf("inspection deferred: Retry-After %s", value) }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("discovery status %d: %s", resp.StatusCode, body)
        }
        fmt.Println(string(body))
        return nil
    }
    return fmt.Errorf("inspection retry budget exhausted")
}

type Event struct {
    At int
    Kind string
    Intent string
    Suppressed bool
}

type Journal struct {
    Expires int
    Next int
    Sends int
    Failures int
    Verified bool
    Reserved map[string]bool
}

func (j *Journal) Apply(e Event) string {
    if e.Kind != "send" && e.Kind != "wrong" && e.Kind != "valid" {
        return "invalid"
    }
    if e.Kind == "send" {
        if e.Intent == "" { return "invalid" }
        if j.Reserved[e.Intent] { return "existing-intent" }
    }
    if e.At < 0 { return "invalid" }
    if j.Verified || e.At >= j.Expires { return "closed" }
    if j.Failures >= 3 { return "lockout" }
    if e.Kind == "wrong" {
        j.Failures++
        return "rejected"
    }
    if e.Kind == "valid" {
        if j.Sends == 0 { return "no-challenge" }
        j.Verified = true
        return "verified"
    }
    if e.Suppressed { return "suppressed" }
    if e.At < j.Next { return "cooldown" }
    if j.Sends >= 2 { return "send-cap" }
    if j.Reserved == nil { j.Reserved = make(map[string]bool) }
    j.Reserved[e.Intent] = true
    j.Sends++
    delay := 30
    if j.Sends == 2 { delay = 90 }
    j.Next = e.At + delay
    return "reserved"
}

func main() {
    if err := inspect(); err != nil { panic(err) }
    cases := []struct {
        Event Event
        Want string
    }{
        {Event{0, "send", "dev-signup-1", false}, "reserved"},
        {Event{1, "send", "dev-signup-1", false}, "existing-intent"},
        {Event{29, "send", "dev-signup-2", false}, "cooldown"},
        {Event{30, "send", "dev-signup-2", true}, "suppressed"},
        {Event{30, "send", "dev-signup-2", false}, "reserved"},
        {Event{119, "send", "dev-signup-3", false}, "cooldown"},
        {Event{120, "send", "dev-signup-3", false}, "send-cap"},
        {Event{121, "wrong", "", false}, "rejected"},
        {Event{122, "wrong", "", false}, "rejected"},
        {Event{123, "wrong", "", false}, "rejected"},
        {Event{124, "valid", "", false}, "lockout"},
        {Event{300, "valid", "", false}, "closed"},
    }
    j := Journal{Expires: 300}
    for i, c := range cases {
        got := j.Apply(c.Event)
        if got != c.Want {
            panic(fmt.Sprintf("event %d: got %s, want %s", i, got, c.Want))
        }
    }
    success := Journal{Expires: 300}
    if success.Apply(Event{0, "send", "dev-signup-ok", false}) != "reserved" ||
        success.Apply(Event{10, "valid", "", false}) != "verified" ||
        success.Apply(Event{11, "valid", "", false}) != "closed" {
        panic("completion must close the challenge")
    }
    fmt.Println("Authorization replay passed")
}
```

The valid event represents the result of trusted credential validation; it must never be accepted directly from a client. This program is a sequential policy fixture, not an authentication server, cryptographic verifier, database, or delivery adapter. Production admission must atomically reserve the intent and increment counters across replicas, using authoritative server time and storing enough outcome data to answer replays without dispatching again. The map demonstrates intent deduplication only. It does not make those writes durable.

Daily budgets need separate records keyed by phone, IP, and device. For the trial, propose six admitted sends per phone and device per day, and measure the effect of a separately selected shared-IP threshold; a new challenge must not reset those counters. Check suppression before dispatch and recheck authorization when queued work reaches the sender. Keep provider retries under the same authorized intent and verify the selected capability's idempotency contract before relying on a header. A provider deduplication window does not replace the application's retention decision.

## Retention checklist for the delivery experiment

Use the proposed 120-signup fixture for each applicable transport, keeping destination cohorts, content, and send schedule fixed. Include duplicate submissions, the 29-second and 30-second boundary, a suppressed destination, a response whose outcome is initially unknown, three failed verifications, and a late observation after expiry. Use controlled accounts. For SMS, hold encoding constant as well: Twilio's segmentation guidance distinguishes GSM-7 from UCS-2, so a visible message count alone is an insufficient explanation of delivery volume.

Require zero extra authorizations for duplicate intents, zero early resends, zero dispatches to suppressed destinations, and zero successful redemptions after expiry or lockout. Then observe completion for ten minutes, reporting both completion before the five-minute credential expiry and the unresolved fraction of all authorized intents. Polling cadence belongs in that record because it affects when evidence becomes visible. These are pass criteria and measurement instructions; no provider has been assigned a measured result here.

Correctness comes first.

Among candidates passing those conditions, prefer the one with stronger timely completion in the required destination cohort, provided the remaining journal can explain every authorization after deletion. If the sample cannot separate candidates, keep the result inconclusive rather than turning an integration preference into a reliability claim. Repeat against two concurrent backend replicas before adoption: the sequential replay does not establish atomic admission under contention.

For a proposed retention experiment, remove detailed transport payloads after 24 hours and keep a minimal authorization journal for seven days, subject to the organization's actual legal and security review. Retain opaque challenge and intent identifiers, policy version, transition times, outcome references, and the counters necessary to reconcile the trial; avoid retaining raw OTPs, live verification links, full phone numbers, or IP addresses in the diagnostic export. Daily abuse controls still require an appropriately protected identity representation until their window closes. These are test policies, not universal deletion schedules.

The deliberate loss is message-body and recipient-level forensic reconstruction after deletion. A compact journal can explain that a resend was authorized and whether completion was observed, but it cannot reconstruct deleted provider payloads or prove what a recipient saw. If that evidence is necessary for an investigation, obtain it through a separately governed process before its retention boundary; indefinite diagnostic retention should not be the hidden prerequisite for a successful signup service.

## References

The following primary references separate delivery transport, SMS accounting, and verification ownership. They do not establish comparative performance.

## Further reading

- [Amazon SES documentation](https://docs.aws.amazon.com/ses/latest/dg/Welcome.html)
- [Twilio SMS segmentation](https://www.twilio.com/docs/glossary/what-sms-character-limit)
- [Twilio Verify documentation](https://www.twilio.com/docs/verify)
- [Amazon SNS SMS documentation](https://docs.aws.amazon.com/sns/latest/dg/sns-mobile-phone-number-as-subscriber.html)

If this ownership boundary fits your system, start with the first-party [SMS OTP resend cooldown guide](https://docs.infrai.cc/en/guides/sms/answers/nodejs-sms-otp-login-api-example-resend-cooldown-verify/) when preparing the REST trial adapter.
