# How to Alert on Tutoring Failures Using Reconciled Metrics API Evidence

When polling a metrics API for tutoring failures, reconcile the agent's closed accounting window before evaluating an alert threshold; otherwise, a valid failure signal can assign retry costs to the wrong cohort.

TL;DR: Poll a metrics API for a closed window containing terminal loop outcomes, end-to-end latency, and attributed cost. Validate that evidence, evaluate a threshold, and send a notification with a stable idempotency key. Treat missing evidence as an observation failure. A scheduled poller can be small, but the reconciliation contract cannot be implicit.

This engineering decision record proposes a minimal implementation for an edtech tutoring agent. Its principal question is which lesson cohort owns the work performed by an agent loop, including unsuccessful attempts; the failure alert should carry enough evidence to answer that question without retaining student prompts. The examples below are synthetic fixtures and proposed interface contracts, not production measurements, external API specifications, or benchmarks.

The reader looking for a simple scheduled failure alert can use this design from an existing Node.js application: run the independent poller on the schedule and expose the agreed metrics document from the application. The implementation here uses Go throughout. It needs no particular monitoring service, and it makes no claim about hosting charges or free service allowances.

## How should polling a metrics API attribute tutoring failures?

Start with invariants. In this proposed contract, each agent loop has one terminal outcome, while every execution attempt contributes its usage to that loop's cohort; retries therefore increase attributed cost without manufacturing additional completed lessons. A window becomes closed only after its terminal outcomes and attempt costs reconcile.

Count the loops. Preserve the attempts. A retry still belongs to the original lesson's accounting record.

The producer, rather than this poller, must maintain the event identities and perform that reconciliation. A repeated usage event must not increase the cohort total, and a repeated terminal event must not create a second outcome. That is an exactly-once accounting objective built on idempotent ingestion; assigning a stable identifier to an alert alone cannot establish it.

For the runnable example, a synthetic window contains 40 terminal loops, of which 3 failed, with 36,000 milliseconds of summed end-to-end latency and 2,600 internal cost units. These units are deliberately defined as accounting units for the fixture, without a currency conversion. The proposed threshold requires at least 20 terminal loops, at least 3 failures, and a failure fraction of at least 5 percent. The example therefore qualifies at 7.5 percent, and its arithmetic mean latency is 900 milliseconds. These values demonstrate a decision; choose operational thresholds from the tutoring service's objectives.

An open window, negative total, or impossible failure count is a separate evidence problem. Do not silently substitute zero.

A failed poll also says nothing conclusive about whether a student received an answer.

Privacy constrains the evidence. Use an opaque cohort identifier rather than a learner identifier, exclude conversation text, and establish access controls and retention rules for both metrics and the notification receiver. This design does not establish compliance with education privacy law, authorize processing student records, or make an append-only application log a regulatory audit system. Those limits require review against the actual deployment and jurisdiction.

## Step 1 Define the accounting contract and threshold

Place the following code in `rules.go`. It is the decision portion of the runnable program assembled in the next section; its explicit validation keeps an incomplete accounting window from masquerading as healthy teaching traffic. The mean covers terminal loops only, so an operational view of currently running loops remains a separate requirement.

```go
package main

import "fmt"

type Snapshot struct {
	WindowID      string `json:"window_id"`
	Cohort        string `json:"cohort"`
	Closed        bool   `json:"closed"`
	TerminalLoops int64  `json:"terminal_loops"`
	FailedLoops   int64  `json:"failed_loops"`
	LatencyMS     int64  `json:"latency_ms"`
	CostUnits     int64  `json:"cost_units"`
}

func evaluate(s Snapshot) (bool, error) {
	if s.WindowID == "" || s.Cohort == "" || !s.Closed {
		return false, fmt.Errorf("accounting window is unidentified or open")
	}
	if s.TerminalLoops < 0 || s.FailedLoops < 0 ||
		s.FailedLoops > s.TerminalLoops || s.LatencyMS < 0 || s.CostUnits < 0 {
		return false, fmt.Errorf("invalid accounting totals")
	}
	if s.TerminalLoops == 0 && (s.LatencyMS != 0 || s.CostUnits != 0) {
		return false, fmt.Errorf("usage exists without terminal loops")
	}
	if s.TerminalLoops < 20 || s.FailedLoops < 3 {
		return false, nil
	}
	return float64(s.FailedLoops)/float64(s.TerminalLoops) >= 0.05, nil
}
```

The last validation follows this particular closed-window contract: all usage in the document belongs to terminal loops. If the service needs to report spending on unfinished loops, give that spending a separate field and accounting lifecycle. Mixing it into this denominator would obscure the very attribution the alert is supposed to explain.

Compare the available evidence paths before connecting the poller:

| Evidence path | Attribution boundary | Operational consequence |
| --- | --- | --- |
| Process exit status | Poller execution | Suitable for detecting an unsuccessful collection job; contains no lesson accounting evidence |
| Cumulative failure counter | Producer lifetime or reset interval | Requires explicit reset and window handling before linking failures to cohort costs |
| Reconciled closed-window snapshot | Cohort and terminal loop window | Chosen here; permits repeatable evaluation but delays the accounting alert until the window closes |

The trade-off is delayed notification in exchange for reproducible attribution. This approach is not suitable for an immediate availability alarm: if waiting for reconciliation violates the service's response objective, operate a separate immediate signal and link it to the later accounting record.

Do not invent a cost total to make the early signal look complete.

## Step 2 Poll once and deliver an identifiable notification

Save this second file as `main.go`; run `go run main.go rules.go` after configuring `METRICS_URL` and `ALERT_URL`. Both are endpoints that the operator supplies. The metrics endpoint must return one `Snapshot`, while the alert receiver must implement the idempotency contract described below. Schedule the same command with cron if an existing scheduler already supplies execution and failure reporting; the program intentionally runs once per invocation.

```go
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"time"
)

func poll(client *http.Client, metricsURL, alertURL string) error {
	res, err := client.Get(metricsURL)
	if err != nil {
		return fmt.Errorf("metrics request: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("metrics status: %d", res.StatusCode)
	}
	var s Snapshot
	dec := json.NewDecoder(io.LimitReader(res.Body, 65537))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&s); err != nil {
		return fmt.Errorf("metrics document: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return fmt.Errorf("metrics document has trailing data or exceeds limit")
	}
	breach, err := evaluate(s)
	if err != nil {
		return err
	}
	if !breach {
		return nil
	}
	identity, err := json.Marshal([]string{s.Cohort, s.WindowID, "failure-v1"})
	if err != nil {
		return err
	}
	key := fmt.Sprintf("%x", sha256.Sum256(identity))
	body, err := json.Marshal(struct {
		Key      string   `json:"key"`
		Rule     string   `json:"rule"`
		Evidence Snapshot `json:"evidence"`
	}{key, "failure-v1", s})
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, alertURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	ack, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("alert delivery: %w", err)
	}
	defer ack.Body.Close()
	if ack.StatusCode < 200 || ack.StatusCode >= 300 {
		return fmt.Errorf("alert status: %d", ack.StatusCode)
	}
	log.Printf("alert acknowledged key=%s window=%s cohort=%s", key, s.WindowID, s.Cohort)
	return nil
}

func main() {
	metricsURL, alertURL := os.Getenv("METRICS_URL"), os.Getenv("ALERT_URL")
	if metricsURL == "" || alertURL == "" {
		log.Fatal("METRICS_URL and ALERT_URL are required")
	}
	client := &http.Client{
		Timeout: 5 * time.Second,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	if err := poll(client, metricsURL, alertURL); err != nil {
		log.Fatal(err)
	}
}
```

The five-second timeout and bounded document reader are proposed collection limits, not measurements of acceptable student latency. Redirects are refused so that a delivery response cannot silently turn the configured notification destination into a different request path. Authentication, trusted endpoint configuration, and network access policy remain deployment responsibilities; the example intentionally contains no credentials.

The receiver must bind the idempotency key to the evidence, durably record acceptance, and arrange notification delivery through a recoverable outbox before acknowledging success. Repeating an identical accepted request should return success without creating another notification intent. A conflicting payload under an existing key should be rejected and investigated. Including the rule version prevents a later policy revision from silently reusing an earlier decision's identity.

An HTTP acknowledgment is not proof that a human saw an alert.

The program logs acknowledgments, which are useful operational evidence, but it has no durable local queue and its log is not a complete audit trail. Retain the original snapshot, rule version, receiver acceptance, and delivery outcome in the controlled audit system. Distinguish those events.

There is another boundary: a scheduler supplies opportunities to run, not replay of every accounting window. Consider a synthetic interruption in which the poller reads window A, the receiver accepts its notification, and the connection closes before the response reaches the poller; if the producer advances immediately to window B, the next scheduled invocation cannot resolve A merely by looking at B's totals. Keep the metrics document stable until acknowledged, or replace this single-snapshot contract with an acknowledged backlog before using it where missing a window is unacceptable. The receiver's acceptance record must then be available to resolve the uncertain delivery, and the replay must use the original window identity rather than the time of the retry. A second notification with a fresh identity would conceal the accounting error instead of repairing it. Late accounting corrections also require a revision or adjustment record, because changing A's cost under the original identity would violate the receiver's payload binding; the code assumes a closed document is immutable.

## Step 3 Verify repeated polls before enabling the schedule

Save the following as `main_test.go` and run `go test main.go rules.go main_test.go`. It serves the synthetic snapshot and models a receiver that creates one notification intent per key. Two polls exercise duplicate delivery explicitly. This verifies the poller's stable identity against that model; it does not certify a deployed receiver's storage transaction or crash recovery.

```go
package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestRepeatedPoll(t *testing.T) {
	s := Snapshot{"lesson-window-001", "algebra-cohort-a", true, 40, 3, 36000, 2600}
	metrics := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(s); err != nil {
			t.Error(err)
		}
	}))
	defer metrics.Close()
	var mu sync.Mutex
	seen := make(map[string]bool)
	deliveries, attempts := 0, 0
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Idempotency-Key")
		if r.Method != http.MethodPost || key == "" {
			http.Error(w, "missing notification identity", http.StatusBadRequest)
			return
		}
		mu.Lock()
		attempts++
		if !seen[key] {
			seen[key] = true
			deliveries++
		}
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer receiver.Close()
	for i := 0; i < 2; i++ {
		if err := poll(metrics.Client(), metrics.URL, receiver.URL); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if attempts != 2 || deliveries != 1 {
		t.Fatalf("attempts=%d notification intents=%d", attempts, deliveries)
	}
	invalid := s
	invalid.FailedLoops = 41
	if _, err := evaluate(invalid); err == nil {
		t.Fatal("accepted impossible failure count")
	}
	open := s
	open.Closed = false
	if _, err := evaluate(open); err == nil {
		t.Fatal("accepted open accounting window")
	}
}
```

Before rollout, add deployment tests for malformed documents, timeouts, rejected notification requests, changed evidence under the same identity, and a receiver restart after durable acceptance but before acknowledgment. A useful acceptance criterion is that every accepted snapshot can be traced to a rule decision and notification outcome, including attempts that were retried. A missing acknowledgment must remain distinguishable from a rejected decision.

Begin with evaluation enabled and notification delivery gated, retaining decisions for comparison with the accounting records. The feature-toggle reference discusses separating deployment from release; that distinction is useful here because changing a notification policy should not require disabling the collection path. Give the temporary gate an owner and removal condition. Otherwise, a forgotten gate becomes a source of unexplained silence.

## Rejected option and its valid use case

The rejected option is alerting solely on a polling process's exit status and labeling that event with the most recently observed cost. It is attractive for a small cron job, but the cost may belong to a different window, and a delivery timeout can leave notification acceptance uncertain. That ambiguity defeats reconciliation even when the failure alert itself arrives promptly.

Exit-status alerts remain appropriate for reporting that the collection job did not complete; their evidence is the job outcome, and they should say so. The appender reference concerns a different runtime, but it offers a relevant boundary for the audit design: emitting a log event needs an explicitly configured destination. For tutoring agent accounting, retain the reconciled evidence and the delivery record deliberately, and keep the immediate collection alarm separate from the attributable lesson-failure decision.

## References

- Martin Fowler, Feature Toggles: https://martinfowler.com/articles/feature-toggles.html
- Logback manual, Appenders: https://logback.qos.ch/manual/appenders.html
