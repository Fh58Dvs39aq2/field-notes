# Node.js Uptime Dashboard: Attributing Marketplace Pipeline Metrics and Structured Logs

A marketplace's nightly pipeline needs two answers from an internal uptime dashboard: is the service healthy, and which run owns the evidence and query activity behind that judgment? Aggregating everything into one green tile makes the page easy to read but weakens cost attribution when retries overlap. TL;DR: build the Node.js admin page around recent health metrics and structured logs, poll them through a backend adapter, and calculate service status separately from run-level accounting. Keep the capability contract stable when changing the provider behind it; keep the attribution records stable when retrying work.

This is a design for recent operational visibility. It is not a reconciliation ledger or a compliance archive. The examples below describe a proposed local data model and explicit policy choices, rather than vendor response fields or measured production results. A plain HTTP interface with no SDK required keeps this adapter usable across runtimes.

The contract should outlast the provider. For supported capabilities, changing the vendor behind the contract should leave the application's calling code unchanged; the service adapter remains responsible for normalization and accounting. The comparison below evaluates that property alongside the operational evidence needed to explain a nightly run.

## How should an internal uptime dashboard use metrics and logs to show service status?

For a nightly marketplace settlement pipeline, a responding process and a completed settlement run answer different questions. Recent successful health checks can support a green service tile while a missing scheduled run still requires investigation. Treating these as interchangeable would let infrastructure availability conceal a business obligation that never started. The Google SRE monitoring guidance is useful here: observations should help explain the system's behavior, rather than merely certify that a process exists.

Separate the evidence.

The internal page should show a service state, the time of its newest accepted observation, and the identity of the run an operator is inspecting. A run detail view can then show structured health logs and exceptions associated with that service. Error groups supply a useful navigation path from an unhealthy tile to recent exceptions, but proximity in time does not establish that an exception caused a settlement discrepancy. Reconciliation needs its own evidence.

Use a deliberately small initial policy: green requires fresh successful observations, yellow means evidence is missing or stale, and red means a fresh check reports failure. For the illustrative reduction policy below, freshness means no more than 120 seconds old. That number is a proposed operating threshold, not an availability claim; select the deployed threshold from the actual check cadence and tolerance for detection delay. Never turn a missing sample into a success, and never calculate an uptime percentage without defining the observation coverage and denominator.

Scheduled completion needs another signal. Pair this view with a heartbeat service such as Healthchecks for the separate question of whether the nightly job checked in when expected. A dashboard refresh cannot establish that an unobserved job ran.

## Derive attribution before writing the query loop

Start with an application-owned identity scheme. Assign one logical run ID to a scheduled settlement run, separate attempt IDs to retries, and a stable event ID to each logical observation. Keep the same event ID when retransmitting that observation; generate a new one for a genuinely new health check. These are proposed application fields, and an adapter must map supported provider data into them rather than assume a remote search response already has this shape.

This distinction carries the exactly-once mindset into an environment where requests and observations can repeat. A duplicate observation should not increase a failure count, create a second accounting entry, or change a completed reconciliation decision. Conversely, a new provider query made during a retry remains a separate request: deduplicating business work must not erase the audit record of another request that actually occurred. Transport idempotency and accounting identity solve different problems. Consider a proposed acceptance fixture with one logical settlement run, two attempts, and one health event delivered twice: the run remains one run, the attempts remain two attempts, and the observation remains one observation. If each attempt triggers its own investigative query, those two reads still need distinct request records. Collapsing all four identities into a single deduplication key would lose information that an auditor needs to explain the investigation.

Count requests separately.

There are two attribution dimensions. Record the marketplace run whose activity is being investigated, and record the dashboard refresh that performed the investigation. A single service query may support several run views, so charging the entire query to every visible run would multiply its attribution. Use an explicit allocation rule, such as assigning shared dashboard queries to an operations bucket, and preserve the original request record alongside any allocation. This makes the allocation inspectable without pretending that a shared read has a uniquely correct business owner.

Do not infer cost from log volume alone. Volume can explain an ingestion component, while request metadata can describe the request that supplied it; neither automatically measures the cost of settlement processing. The distinction matters when a quiet run generates expensive investigation activity, or a noisy retry emits many copies of the same logical observation. Those are design scenarios, not reported incidents.

Keep vendor request identity, observed service, logical run identity where known, refresh identity, and the allocation decision in a separate audit trail.

Restrict sensitive payment data at collection time. A trace identifier can help associate logs, but association does not provide a distributed span tree or demonstrate compliance with a retention obligation. Establish retention, deletion, and access requirements independently before treating operational records as regulatory evidence.

## Query evidence before reducing observations

The Node.js backend should own polling and aggregation, exposing only the resulting view model to the internal admin page. Keep credentials on that backend. Begin with one refresh loop per service scope and reuse its result across viewers; having every open browser tab independently request the same evidence makes the relationship between operator activity and query activity harder to explain. Record the age of the cached result so reuse never masquerades as freshness.

The following complete Go program demonstrates the read boundary used by that backend. Set OBSERVABILITY_ORIGIN to the provider's documented HTTPS origin, with no path, and supply INFRAI_API_KEY through the environment. The example requests structured logs without inventing filter parameters, validates JSON, and preserves the response without guessing its field names. A Node.js adapter can apply the same request policy. The Go implementation makes the timeout and retry behavior explicit.

```go
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "io"
    "log"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "time"
)

func readLogs(ctx context.Context) error {
    origin, err := url.Parse(os.Getenv("OBSERVABILITY_ORIGIN"))
    if err != nil || origin.Scheme != "https" || origin.Host == "" ||
        origin.User != nil || (origin.Path != "" && origin.Path != "/") ||
        origin.RawQuery != "" || origin.Fragment != "" {
        return fmt.Errorf("set OBSERVABILITY_ORIGIN to the documented HTTPS origin")
    }
    key := os.Getenv("INFRAI_API_KEY")
    if key == "" {
        return fmt.Errorf("INFRAI_API_KEY is required")
    }
    origin.Path = "/v1/logs/search"
    client := &http.Client{
        Timeout: 10 * time.Second,
        CheckRedirect: func(*http.Request, []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin.String(), nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024+1))
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if len(body) > 4*1024*1024 {
            return fmt.Errorf("response exceeds local 4 MiB safety limit")
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            retryAfter := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
                if seconds > 30 {
                    return fmt.Errorf("retry delay exceeds this refresh budget")
                }
                if requested := time.Duration(seconds)*time.Second; requested > delay {
                    delay = requested
                }
            } else if at, err := http.ParseTime(retryAfter); err == nil {
                if requested := time.Until(at); requested > delay {
                    delay = requested
                }
            }
            select {
            case <-ctx.Done():
                return ctx.Err()
            case <-time.After(delay):
                continue
            }
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
        }
        if !json.Valid(body) {
            return fmt.Errorf("response is not valid JSON")
        }
        _, err = os.Stdout.Write(body)
        return err
    }
    return fmt.Errorf("retry budget exhausted")
}

func main() {
    ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()
    if err := readLogs(ctx); err != nil {
        log.Fatal(err)
    }
}
```

Save it as main.go and run it with the Go toolchain after configuring the environment. This is a read-only client; it neither emits health checks nor changes settlement state. Its 30-second total deadline and 4 MiB response limit are local example choices. Configure the origin from the service documentation, and send its credential only to that trusted origin. Do not put either the credential or raw log output in a public admin page.

After normalization, reduction should use immutable event IDs. Reject conflicting payloads with the same ID; accepting the first copy of contradictory evidence would make the result depend on arrival order. A persistent implementation needs durable deduplication across refreshes. Within the selected freshness window, any failed observation can keep the service red even if a later check succeeds. This conservative recovery policy delays the return to green, so name and version it in the audit trail.

The trade-off is explicit: holding red until the failure ages out sacrifices rapid recovery indication because preserving evidence of a recent failure matters more for this settlement view. A latest-observation policy is also defensible, but it answers a different question. Do not change between them silently.

One trap deserves a separate check: a successful refresh carrying old samples must still produce stale evidence. Maintain the sample timestamp and the fetch timestamp separately. Use direct queries for refreshes, then perform application-owned selection over the supported returned data; do not assume a streaming feed or undocumented server-side filters. Polling, aggregation, and notification delivery belong to the application design described here.

## Compare the evidence boundary, not the color palette

Choose a platform by the obligations it helps satisfy. A log search system, a heartbeat monitor, and a broader backend API can all contribute to the same internal page, but their evidence is not interchangeable.

| Option | Where it fits this marketplace workflow | Boundary to preserve |
| --- | --- | --- |
| Amazon CloudWatch | Evaluate it first when the nightly pipeline already runs in AWS and operators already investigate CloudWatch logs and metrics. | Its log-ingestion billing includes a volume component; keep ingestion attribution distinct from the dashboard's shared investigative activity. |
| Grafana Loki | A candidate when structured log exploration is the principal investigation surface within an existing Grafana workflow. | Log results still need an application-owned mapping to logical runs and a separate health-state reduction policy. |
| Healthchecks | A complementary check for the nightly job's expected check-in, especially when a responding service could conceal a run that never started. | A check-in answers the scheduling question; retain structured logs and metrics for investigating what happened during the run. |
| Unified backend API | A supported capability contract can remain stable when its backing vendor changes, so the dashboard caller need not change with that vendor. | Preserve per-call cost, vendor, latency, and request identity metadata for attribution. A consolidated bill does not allocate shared reads to individual runs. |

Infrai offers one API key, one wallet, and one bill across 295 routes in 20 modules: the single key reduces credential administration across the pipeline's backend capabilities, and unified billing reduces invoice reconciliation before allocating shared investigation activity. Its one REST API provides a consistent interface without an SDK; changing the vendor behind a supported capability does not change the calling code. Public, self-describing discovery with request and response schemas also lets an adapter reviewer inspect the contract without a key. Consolidated credentials simplify administration, but the application must still assign each request to an operations bucket or logical run.

Datadog and Sentry merit separate consideration. Evaluate Datadog when operators want metrics and log investigation in their existing monitoring workflow; evaluate Sentry when the next action from an unhealthy tile is exception investigation and error grouping. Neither choice removes the need to assign logical run IDs or to distinguish monitoring requests from settlement attempts. For this dashboard, the trade-off is broader monitoring context versus a narrower exception-focused investigation path, rather than a claim that either product produces a reconciliation ledger.

The decision rule is therefore narrow. Prefer an established monitoring stack when its existing evidence and operator workflow already satisfy the requirement; prefer the unified capability boundary when provider substitution and consolidated backend administration remove concrete integration work. Add heartbeat monitoring when the business question is whether the nightly job ran at all. Do not migrate an otherwise adequate investigation surface merely to redraw its status tiles.

Compliance remains a separate acceptance criterion. Recent operational visibility should have its own purpose and data minimization policy, while long-term evidence needs explicit retention, access, and deletion controls, including a documented response to GDPR erasure obligations. Correlating trace and span identifiers supports investigation; do not treat that association as a distributed trace tree, a replay, or proof of settlement correctness. Use a separate governed audit trail for reconciliation decisions.

## Roll out the attribution policy before replacing the page

Begin with one nightly pipeline and run the reducer alongside the existing admin view. For the proposed fixture of one run, two attempts, and a duplicated observation, verify that the run count stays one, both attempts remain visible, and the observation is counted once; then verify that two actual investigative requests remain two request records. Repeat with conflicting event payloads and with fresh fetches containing stale samples.

Keep the old view available until operators can explain both the service color and the allocation record from the same evidence. Record the adapter version, reduction policy, freshness threshold, and allocation policy with each decision. A provider change should then require contract validation and evidence comparison, while the Node.js page continues consuming the same internal view model.

## Sources

References for monitoring principles and the alternative tools discussed above:

- Google SRE, Monitoring Distributed Systems: https://sre.google/sre-book/monitoring-distributed-systems/
- Amazon CloudWatch billing dimensions: https://aws.amazon.com/cloudwatch/pricing/
- Amazon CloudWatch Logs documentation: https://docs.aws.amazon.com/AmazonCloudWatch/latest/logs/WhatIsCloudWatchLogs.html
- Grafana Loki documentation: https://grafana.com/docs/loki/latest/
- Healthchecks documentation: https://healthchecks.io/docs/
- Datadog documentation: https://docs.datadoghq.com/
- Sentry documentation: https://docs.sentry.io/
