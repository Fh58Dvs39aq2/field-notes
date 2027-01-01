# Why I Chose Cron Job Logs for Missed Run Detection (Pricing Audits)

For cron job heartbeat monitoring, keep an independent schedule ledger and two lifecycle events per occurrence to detect missed pricing runs without retaining every progress message. For a property management backend rolling out a pricing rule behind a flag, that is the least complex design I would choose when the main concern is signal quality versus noise. The observability bill in this design has three components: event ingestion, searchable retention, and detector queries. Their relative monetary weight requires actual rates; their event volumes can be calculated before selecting any service.

TL;DR: For Next.js or Node.js cron jobs, replace a heartbeat check only after an independent observer can distinguish a missing start, a late completion, and a recorded failure. Keep metrics for aggregate health, bounded logs for diagnosis, and durable occurrence records for reconciliation. A heartbeat alone does not establish that the new pricing rule committed its result.

## Count the evidence before choosing retention

Consider an explicitly hypothetical workload: 1,000 properties, one scheduled pricing evaluation per property per hour, and 20 progress events plus a start and completion event per evaluation. That produces 528,000 events per day: 1,000 × 24 × 22. Progress accounts for 480,000 of them, so it dominates this example's event count. Keeping only the two lifecycle events reduces that stream to 48,000 daily events. These are design assumptions and arithmetic, not production measurements or a prediction of a provider's bill; event size, indexing, compression, and query patterns would determine how those counts translate into resource use.

The change that moves the dominant term is straightforward: stop treating each progress message as permanent monitoring evidence. Retain detailed execution logs for a proposed seven-day diagnostic window, while keeping a separate occurrence record according to the applicable audit policy. Seven days is a proposed operational setting, not a compliance requirement. Reducing event volume is useful here because repeated progress messages can also obscure the one missing occurrence that matters.

Keep the obligation.

For each scheduled property evaluation, the obligation is a pricing decision under a recorded rule revision and flag assignment, followed by an attributable outcome. A stream of reassuring heartbeats cannot substitute for that record, and a compact monitoring event cannot substitute for a financial audit trail. This distinction governs the rest of the design.

## How should cron job heartbeat monitoring distinguish missed pricing runs?

Define an occurrence by the property, job definition, and scheduled instant; preserve the intended rule revision and flag assignment alongside it. Attempts belong beneath that occurrence. The observer should create or derive expected occurrences independently of the worker, because a worker that never starts cannot report its own absence. For a recurring local-time schedule, explicitly define the time zone and daylight-saving policy before materializing those instants. Otherwise the detector and scheduler can disagree about whether an obligation existed.

A proposed contract separates three conditions. A missing start means that the start deadline passed without an accepted start event. A late completion means that a start exists but the completion deadline passed without a terminal outcome. A recorded failure means that execution ended unsuccessfully; it deserves a failure signal rather than another missed-run page. Neither silence nor a start event proves that a price changed.

For an illustrative hourly contract, allow two minutes to start and ten minutes to complete, both measured from the scheduled instant. These thresholds are configuration examples; choose production thresholds from the scheduler's delivery behavior and the business deadline for making prices available. A recurring job that legitimately runs longer needs a different contract. Monitor the observer's own evaluation freshness as well, since a silent detector leaves these deadlines unenforced.

This is where I choose specificity over apparent simplicity: the alert identifies the missing business obligation, while the heartbeat describes execution activity. They answer different questions.

## Make the detector quiet without losing the failure

The following Go example is a pure decision function for an observer outside the application runtime. It illustrates the deadline logic for workers hosted in a Next.js or Node.js system; it does not implement scheduling, storage, or message delivery. Its input must already be a reconciled snapshot of one occurrence, with terminal outcomes authenticated and associated with the correct attempt history.

```go
package monitor

import "time"

type Outcome string

const (
    Pending   Outcome = "pending"
    Committed Outcome = "committed"
    Failed    Outcome = "failed"
    Skipped   Outcome = "skipped"
)

type Occurrence struct {
    ScheduledAt time.Time
    StartedAt   *time.Time
    Outcome     Outcome
}

func Signal(now time.Time, run Occurrence) string {
    switch run.Outcome {
    case Committed, Skipped:
        return "none"
    case Failed:
        return "execution_failed"
    case Pending:
        // Continue to the occurrence deadlines.
    default:
        return "invalid_outcome"
    }
    if run.StartedAt == nil {
        if !now.Before(run.ScheduledAt.Add(2 * time.Minute)) {
            return "missing_start"
        }
        return "none"
    }
    if !now.Before(run.ScheduledAt.Add(10 * time.Minute)) {
        return "late_completion"
    }
    return "none"
}
```

An intentionally disabled flag should produce an explicit skipped outcome under the chosen contract, with its reason preserved in the audit record. That prevents expected exclusions from appearing as outages. A skipped evaluation must not masquerade as a committed price, however: the reconciler should still be able to explain which properties received a new rule and which retained their previous decision. The function assumes that this eligibility decision has already been validated.

Deduplicate notifications by occurrence and condition, and record recovery when the condition clears. Grouping solely by error text can collapse distinct missing properties into one opaque incident; including every attempt identifier in the grouping key can instead fragment a single unresolved obligation. Event grouping and fingerprint mechanics provide a useful vocabulary for this distinction [1]. The actual grouping policy remains a design decision.

Aggregate pages when one scheduler failure affects many properties, but keep the affected occurrence keys available for reconciliation. Quiet must mean fewer duplicate notifications, not fewer recorded obligations.

## Treat completion as an auditable commit

Use an exactly-once mindset for the business effect: assign an idempotency key to the scheduled pricing obligation, make repeated delivery converge on one authoritative decision, and preserve each attempt in the audit trail. This is a requirement to implement and test, not a guarantee supplied by a heartbeat. A retry after a timeout must consult the recorded decision before attempting another mutation. In particular, a flag change between attempts must not silently turn a replay into a different pricing calculation; preserve the original revision or create an explicitly authorized replacement obligation.

The difficult boundary is a committed price whose completion event has not yet arrived. If the application writes the price and then independently sends a monitoring event, an interruption between those operations creates ambiguous silence. One proposed implementation records the business result and a pending completion notification in the same database transaction, then delivers that notification through a retryable dispatcher. The observer should reconcile against the authoritative result before interpreting late telemetry as missing business work. This requires transactional support and adds a dispatcher to operate.

That is the trade-off I would accept for pricing correctness.

Keep property identifiers and occurrence keys in access-controlled diagnostic records rather than using them as unrestricted metric dimensions. Proposed metrics can summarize expected occurrences, missing starts, late completions, failures, and observer freshness by job and rollout cohort. Diagnostic logs can carry the rule revision, attempt identifier, and reconciliation result; an appender is a log-writing extension point, not evidence that a business transaction committed [2]. Keeping these responsibilities distinct also makes ownership clearer: the application team defines completion, and the operations team owns evaluation freshness and notification delivery.

Test the boundaries before widening the flag: no start, a duplicate start, a completion received before a delayed start, a committed result with delayed telemetry, a failed attempt followed by an authorized retry, and an intentional skip. Specify whether each test should page, reconcile, or remain quiet. Then verify that a rollback changes future eligibility while preserving the explanation of decisions already made.

## What I would stop keeping

For this contract, I would stop keeping routine progress messages beyond the diagnostic window and avoid indexing full pricing inputs in the monitoring stream. Preserve the minimum audit evidence needed to identify the obligation, its authorized rule, its outcome, and any reconciliation or replay. Access restrictions, deletion rules, and the required retention period need approval under the organization's applicable obligations; neither a seven-day log window nor the presence of an audit table establishes compliance.

There is a real diagnostic cost. Once detailed logs expire, the team may establish that a property missed its deadline and reconstruct the committed decision while remaining unable to recover the intermediate execution path. A long-tail dispute may therefore need evidence outside the monitoring system. Decide which inputs must be preserved for authorized reconstruction before discarding them; collecting every heartbeat does not resolve that question.

My choice is conditional: use this compact contract when occurrence records and independent deadline evaluation can establish the pricing obligation reliably. If they cannot, retain the existing heartbeat check while building those guarantees. A replacement is ready when it detects absence, distinguishes failure from delay, and supports reconciliation without turning routine progress into incident noise.

## Further reading

References

1. Event grouping and fingerprint mechanics: https://docs.sentry.io/concepts/data-management/event-grouping/
2. Appenders and custom log-writing extension points: https://logback.qos.ch/manual/appenders.html
