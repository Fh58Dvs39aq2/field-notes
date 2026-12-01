# How to Assess Startup Transactional Email Deliverability — Service Choice Through Evidence

Choose the simplest transactional email service whose evidence can explain a healthtech signup verification from submission through bounce handling and suppression, within the startup's intended EU and US processing arrangements. The deciding constraint is the evidence needed to approve launch: a convenient sending interface cannot, by itself, establish that a later retry was permissible or that the team can reconstruct a disputed notification.

Short answer: compare evidence completeness before interface convenience. Require authenticated domain sending, documented submission semantics, recoverable feedback, and a suppression list that survives retries and account restarts. Use API polling when its documented retrieval window and recovery behavior meet the team's requirements; treat domain warmup as an observed operating process, with no universal daily schedule.

This architecture decision record takes an evidence-minimization approach: collect enough to justify a verification decision without copying the verification link, token, or clinical context into another operational dataset. The examples below are synthetic acceptance criteria, not production measurements. There is no product ranking.

## How should a startup test transactional email deliverability before service choice?

Step 1 is to define the question an auditor or an incident reviewer should be able to answer. For a synthetic notification named `signup-a:verify:1`, the record should connect a submission decision to a pseudonymous recipient key, identify the source of subsequent feedback, and explain whether that recipient remains eligible for another verification. An automatic retry retains the logical notification identity. An explicit request for a replacement link receives a new generation, while retaining the same recipient suppression key. Otherwise, a fresh signup attempt can evade the very suppression decision that the feedback processor just recorded.

Keep the boundary explicit.

The proposed invariants are deliberately narrower than an exactly-once delivery promise. A logical notification has one durable dispatch identity; replaying an identified event does not duplicate its effect; a late acceptance observation cannot clear a permanent-failure suppression; and a polling checkpoint advances only with the evidence it represents. Local idempotency protects local state. It does not establish remote exactly-once behavior, and a timeout during submission must remain an unresolved observation until documented remote semantics or reconciliation evidence determine what happened. Switching senders during that uncertainty can create another delivery attempt.

For this decision, record suppression as a separate recipient-level control rather than treating it as just another message status. The proposal suppresses subsequent sends after a qualifying permanent failure or complaint, subject to a documented mapping of the source's event categories. Release requires a separately authorized decision with its own evidence. The example intentionally has no automatic release path. Consider the synthetic recipient who requests generation 2 after generation 1 has produced a permanent failure: changing the notification identity is correct, but changing the suppression identity would erase the connection between that request and the reason for withholding delivery. The evidence review should follow both identities, reconstruct the order of observations, and verify that the new request remains blocked until a separately recorded release decision exists. This is an acceptance scenario, not a report of an observed incident.

Generation changes are not release decisions.

Minimization has a cost: a short evidence record may be insufficient for investigation. Before launch, the application owner should specify which source identifiers, mapping versions, timestamps, access controls, and retention periods are necessary, then justify each additional field against that purpose. A pseudonymous recipient key is not a claim of anonymization. Its mapping and access policy remain part of the review.

## Compare the records each operating model can produce

Step 2 is to request the same demonstration from every candidate: submit a synthetic signup verification, obtain the documented feedback, replay it, and show how the application reconstructs its suppression decision. The comparison below concerns operating models. It makes no claim that an unnamed service supports any particular capability.

| Operating model | Evidence to obtain before approval | Burden accepted by the startup |
| --- | --- | --- |
| Submission plus API polling | Stable identities, pagination behavior, retrieval window, and a recovery procedure for missed polling intervals | Scheduling, checkpoint persistence, and replay verification |
| Submission plus pushed events and retrieval | Callback authentication, event identity across both paths, replay behavior, and a reconciliation procedure | Callback validation plus a separate completeness check |
| Submission response only | Precise meaning of acceptance and an independently supported route to later failure evidence | Manual or external reconciliation if later feedback is outside the interface |

The simplest choice is the smallest operating model that passes the evidence test. Polling can be reasonable for a small team if its recovery window accommodates the team's response time; callbacks can reduce feedback delay, but they introduce an authenticated ingress path and do not remove the need to identify missing observations. These are workload and ownership trade-offs, not a ranking of interfaces.

For EU and US operations, request evidence about processing locations for recipients, message content, event storage, backups, and support access, alongside the relevant contractual terms. A region selector alone is insufficient evidence for those distinct questions. Healthtech is a scenario, not a legal classification: applicability of health-data obligations and international-transfer requirements needs the organization's qualified review. Sender authentication and an audit trail cannot establish legal compliance on their own.

Retention also changes the decision.

A longer remote event window may make reconciliation easier while creating a larger data lifecycle to account for; a shorter window shifts more responsibility to local ingestion and timely recovery. Reject an arrangement if the team cannot document how those two boundaries fit together.

## Implement a replayable evidence checkpoint

Step 3 is to make the acceptance criteria executable before writing a delivery adapter. Save this single program as `main.go` and run it with the Go toolchain. Its three functions cover the earlier steps: `validate` defines admissible evidence, `apply` stages suppression and event identity changes, and `main` exercises replay and checkpoint recovery. Every step runs through the same standalone example.

The critical path is deliberately local: validate an entire synthetic polling page, stage its effects, then return the new checkpoint together with the updated evidence projection. The caller retains the previous state on error. This models a transaction boundary; an in-memory return value is not durable persistence.

```go
package main

import "fmt"

type Event struct {
    ID        string
    Recipient string
    Kind      string
}

type State struct {
    Cursor     string
    Seen       map[string]bool
    Suppressed map[string]bool
    Audit      []Event
}

func validate(events []Event) error {
    for _, e := range events {
        if e.ID == "" || e.Recipient == "" {
            return fmt.Errorf("missing evidence identity")
        }
        switch e.Kind {
        case "accepted", "permanent_failure", "complaint":
        default:
            return fmt.Errorf("unmapped event kind: %s", e.Kind)
        }
    }
    return nil
}

func apply(old State, events []Event, next string) (State, error) {
    if err := validate(events); err != nil {
        return old, err
    }
    staged := State{
        Cursor:     next,
        Seen:       make(map[string]bool),
        Suppressed: make(map[string]bool),
        Audit:      append([]Event(nil), old.Audit...),
    }
    for k, v := range old.Seen {
        staged.Seen[k] = v
    }
    for k, v := range old.Suppressed {
        staged.Suppressed[k] = v
    }
    for _, e := range events {
        if staged.Seen[e.ID] {
            continue
        }
        if e.Kind == "permanent_failure" || e.Kind == "complaint" {
            staged.Suppressed[e.Recipient] = true
        }
        staged.Seen[e.ID] = true
        staged.Audit = append(staged.Audit, e)
    }
    return staged, nil
}

func check(ok bool, name string) {
    if !ok {
        panic(name)
    }
    fmt.Println("pass:", name)
}

func main() {
    s := State{Cursor: "page-0"}
    page := []Event{
        {"source-a/account-a/event-1", "recipient-a", "permanent_failure"},
        {"source-a/account-a/event-1", "recipient-a", "permanent_failure"},
        {"source-a/account-a/event-2", "recipient-a", "accepted"},
    }
    var err error
    s, err = apply(s, page, "page-1")
    check(err == nil && s.Cursor == "page-1", "page committed")
    check(len(s.Audit) == 2, "duplicate omitted")
    check(s.Suppressed["recipient-a"], "late acceptance preserves suppression")

    s, err = apply(s, page, "page-1")
    check(err == nil && len(s.Audit) == 2, "replay is idempotent")

    bad := []Event{
        {"source-a/account-a/event-3", "recipient-b", "complaint"},
        {"source-a/account-a/event-4", "recipient-c", "unmapped"},
    }
    s, err = apply(s, bad, "page-2")
    check(err != nil && s.Cursor == "page-1", "invalid page retains checkpoint")
    check(!s.Suppressed["recipient-b"] && len(s.Audit) == 2,
        "invalid page leaves no partial effects")
}
```

All 6 checks should print a pass line.

The first page contains 3 observations but only 2 distinct identities. The second page demonstrates a specific trap: if a worker commits the complaint, advances the cursor, and only then notices an unmapped event, it can lose both replay consistency and the ability to explain which observations were skipped. The example rejects the entire page instead.

That choice favors completeness over progress. A production worker therefore needs an owned recovery queue or mapping repair procedure, with an alert for a blocked checkpoint, so that rejecting one page does not leave suppression stale indefinitely. Persist the cursor, deduplication identities, suppression effects, and audit records atomically. Use source-scoped event identities according to the documented uniqueness boundary, and retain enough mapping provenance to explain why a remote event produced a local suppression.

This program assumes that a repeated identity denotes the same event. An adapter must verify that assumption against the source contract and quarantine conflicting payloads; silently accepting a changed event under an existing identity would invalidate the evidence model. It must also associate feedback with a known submission, authenticate its source, and check suppression at dispatch time. Those boundaries are outside this executable example, which generates no tokens and sends no email.

## Stage domain traffic around observable feedback

Step 4 is to connect the approved adapter in a controlled environment and repeat the executable acceptance cases through documented test facilities. Add a restart between applying a page and requesting the next one. Exercise a gap longer than the intended polling interval, unknown submission identifiers, submission uncertainty, and recipient suppression across a replacement-link request. The local program specifies expected state behavior; only the candidate's documented interface can specify real pagination, authentication, or retry parameters.

Start with domain configuration.

Google's sender guidelines supply a public baseline for messages sent to personal Gmail accounts, including authentication requirements and additional requirements for bulk senders. Determine which requirements apply to the intended sending category and verify configuration before raising traffic. The guideline's scope matters: satisfying it does not establish inbox placement across every recipient system or resolve the application's compliance review.

Domain warmup should follow consistent sending and observed feedback rather than a copied calendar of daily volumes. No fixed volume or duration is asserted here. For a healthtech signup, the operating dashboard should distinguish submission acceptance, unresolved submission outcomes, feedback lag, bounce categories, suppression blocks, and successful verification redemption. Those observations answer different questions; a submitted message is not evidence that its recipient completed signup.

Assign an owner for checkpoint age and event mapping changes before rollout. Include polling load, evidence storage, retention work, and on-call recovery in the operating estimate. Price can influence capacity planning, but a low submission cost cannot compensate for a feedback path the team cannot reconcile.

## Reject response-only approval, retain its narrow use case

The rejected option is approving production signup delivery from a successful submission response alone. It is attractive because the first integration is small, yet the evidence ends before later bounce handling and cannot demonstrate why a subsequent verification was suppressed or permitted. Adding an unexplained mutable status field would not repair that gap.

Response-only sending still has a valid use case in a disposable integration test whose purpose is limited to validating request construction and the documented acceptance response. Keep that test's claim narrow. For a real healthtech signup, approve the smallest evidence path that preserves idempotency, accounts for suppression, survives replay, and has an explicit compliance review boundary.

## References

- Google, Email sender guidelines: https://support.google.com/a/answer/81126
