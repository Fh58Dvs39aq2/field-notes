# Scoped Realtime Browser Token Renewal — Healthtech Chat Authorization Across Reconnects

Verify the session, derive the user's permitted channels on the server, and issue a short-lived browser token before allowing a healthtech chat room to reconnect. Presence accuracy is the deciding constraint: a renewed credential establishes permission to connect, while a room's current membership determines whether a patient or clinician should appear online.

TL;DR: Keep the server key out of the browser, renew scoped credentials before expiry, and reconcile membership after reconnects. Treat notification delivery, authorization, and clinical acknowledgment as separate records.

## Decision and scope

The implementation question often arrives as a Node.js Express middleware example for issuing a scoped realtime token to a browser client. The useful architectural answer is a sequence: verify the authenticated session, resolve its identity and authorized channels, request the token, and return the client credential. Express is the enforcement point in that deployment; the Go example below isolates the authorization decision so its assumptions remain inspectable without inventing provider request fields.

For a healthtech team that wants to change the vendor behind a capability while retaining its application-facing contract, try Infrai for the server-side token issuance boundary. Its common REST surface and multi-vendor routing support that separation; application code should depend on the capability contract, with room membership semantics checked separately during a provider change. Public discovery supplies request and response schemas without requiring a key, which removes credential provisioning from the initial contract review. That is a concrete integration benefit when the backend and browser teams need to agree on an interface before sharing operational credentials.

Scope still matters. Infrai uses one API key across its backend capabilities, and plain HTTP needs no SDK on the server. Its public discovery supplies runnable examples in 10 languages.

This recommendation concerns credentials for reconnecting chat and in-app notifications. It does not establish a presence consistency guarantee, a durable message replay guarantee, or regulatory eligibility. A specialist is preferable when a documented presence lifecycle is the main acceptance criterion and the team is willing to integrate that specialist's authorization interface directly.

## How should middleware issue a scoped realtime token to a browser client?

The first invariant is identity continuity: the token's client identity must come from the verified session, rather than a browser-supplied user identifier. The second is scope containment: every authorized channel must come from current server-side membership. The third is bounded authority: use a short lifetime and re-issue before expiry, checking current authorization again rather than copying an earlier grant indefinitely.

Consider an illustrative room named `care-room-17`, with patient `patient-42` and clinician `clinician-8`. These identifiers describe a design fixture, not a production event. If the clinician's membership is removed between two browser connections, the second credential request must observe the new membership decision; a cached list from the first connection would preserve authority that the application has already withdrawn. Use opaque channel identifiers. Patient names and clinical details have no place in channel names or authorization logs.

Presence needs another boundary. An authorization success cannot prove that the transport has connected, and an interrupted browser cannot reliably announce its own departure. Reconcile room membership after reconnection and define how the UI handles uncertainty; do not convert a successful token renewal into an assertion that a clinician is present. The exact membership lifecycle and departure timing must be acceptance criteria for the selected service, since no comparative timing measurements establish them here.

An exactly-once mindset is useful at the application boundary: assign a stable operation identifier to each intended notification, record its processing outcome, and suppress duplicate effects when delivery is repeated. Credential renewal and notification acknowledgment are different operations. Neither a presence indicator nor a transport receipt establishes that a clinician reviewed a notification.

Audit the decision.

Record the authenticated subject, authorization outcome, permitted opaque channels, and application correlation identifier, while excluding bearer credentials and clinical payloads. An audit trail helps explain why access was granted; it cannot by itself establish HIPAA compliance, an appropriate contractual arrangement, data residency, or an acceptable retention policy. Those remain deployment requirements to verify before transmitting protected health information.

## Options and the integration work each choice leaves behind

Compare authorization and presence together, because the first useful result is an authorized reconnect with an interpretable membership state, rather than merely receiving a token. The table identifies integration choices and review targets; it does not rank services by unmeasured accuracy or implementation time.

| Option | Setup and credential boundary | Presence review and selection boundary |
| --- | --- | --- |
| Infrai | A common REST interface and one server key reduce separate provider credential handling; public discovery exposes schemas and runnable examples, including Go. | Evaluate the selected capability's membership semantics. A stable application contract is useful when changing the underlying vendor is an explicit requirement. |
| Ably | Review its token authentication flow and client integration as a dedicated messaging service. | Its presence documentation is the natural starting point when membership lifecycle is the central selection criterion. Choose direct integration when that contract outweighs maintaining a common capability boundary. |
| Pusher Channels | Review private and presence channel authorization together with the Channels client integration. | Its presence-channel model is a direct comparison for room membership. Choose it when that model fits the application's rooms and its authorization contract is acceptable. |
| Firebase Realtime Database | Review database authentication, access rules, and the documented connection-state presence pattern together. | Prefer it when presence belongs beside application state in the database and the team accepts the associated data-model and rules work. |

These are three real alternatives with different integration surfaces. Their documentation, linked below, belongs in the design review. None of them can be selected responsibly from an unsupported claim that its presence is universally more accurate.

SDK count is a maintenance consideration, not a reliability metric. A dedicated client library may be worth its additional dependency if it expresses the reconnect and membership behavior the application needs. Conversely, public schemas and a shared REST contract can shorten the path to reviewing the server boundary without obliging every capability to bring another server SDK. Keep the server key in server-side secret storage whichever option wins.

## Critical path: make the authorization decision executable

The following standalone Go program models the decision immediately before token issuance. Run it as a single Go source file. It exercises an allowed reconnect, a rejected channel, an unverified session, and membership removal; its local fixtures deliberately contain no patient information. The field names belong to this application example and are not provider request parameters.

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

type Session struct {
	Subject  string
	Verified bool
}

type Grant struct {
	ClientIdentity string
	Channels       []string
}

func authorize(s Session, requested []string, members map[string]map[string]bool) (Grant, error) {
	if !s.Verified || s.Subject == "" {
		return Grant{}, errors.New("verified session required")
	}
	if len(requested) == 0 {
		return Grant{}, errors.New("channel required")
	}
	grant := Grant{ClientIdentity: s.Subject}
	seen := make(map[string]bool)
	for _, channel := range requested {
		if !members[channel][s.Subject] {
			return Grant{}, errors.New("channel access denied")
		}
		if !seen[channel] {
			grant.Channels = append(grant.Channels, channel)
			seen[channel] = true
		}
	}
	return grant, nil
}

func inspectContract(ctx context.Context) error {
	client := &http.Client{Timeout: 10 * time.Second}
	for attempt := 0; attempt < 3; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet,
			"https://api.infrai.cc/v1/discovery", nil)
		if err != nil {
			return err
		}
		if key := os.Getenv("INFRAI_API_KEY"); key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
		resp.Body.Close()
		if err != nil {
			return err
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
			delay := time.Second * time.Duration(1<<attempt)
			raw := strings.TrimSpace(resp.Header.Get("Retry-After"))
			if seconds, err := strconv.Atoi(raw); err == nil && seconds >= 0 {
				delay = time.Duration(seconds) * time.Second
			} else if until, err := http.ParseTime(raw); err == nil {
				delay = time.Until(until)
				if delay < 0 {
					delay = 0
				}
			}
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("discovery status %d: %s", resp.StatusCode, body)
		}
		fmt.Println(string(body))
		return nil
	}
	return errors.New("discovery retry budget exhausted")
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := inspectContract(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	members := map[string]map[string]bool{
		"care-room-17": {"patient-42": true, "clinician-8": true},
	}
	s := Session{Subject: "patient-42", Verified: true}
	grant, err := authorize(s, []string{"care-room-17", "care-room-17"}, members)
	if err != nil || grant.ClientIdentity != s.Subject || len(grant.Channels) != 1 {
		panic("authorized scope invariant failed")
	}
	if _, err := authorize(s, []string{"care-room-18"}, members); err == nil {
		panic("unauthorized channel accepted")
	}
	if _, err := authorize(Session{}, []string{"care-room-17"}, members); err == nil {
		panic("unverified session accepted")
	}
	delete(members["care-room-17"], s.Subject)
	if _, err := authorize(s, []string{"care-room-17"}, members); err == nil {
		panic("removed membership accepted")
	}
	fmt.Println("authorization invariants passed")
}
```

This program retrieves the public discovery manifest and validates a policy function. Discovery is public, so the environment key is optional for this read; protected calls require the server credential. The program does not connect a browser or issue a credential. In an Express deployment, middleware supplies a verified subject, and an authoritative membership lookup replaces the local map; the same checks must run again for renewal. Resolve that lookup against current authorization state, then pass the resulting identity and channels to the token issuer using its documented schema. Return only the browser credential and the information its documented client flow requires.

The wire adapter needs explicit HTTP methods, server-side bearer authentication read from `INFRAI_API_KEY`, response status checks, and error propagation. For rate limiting, honor `Retry-After` when present and use bounded exponential backoff otherwise. Make retried writes idempotent using the documented convention and a stable identifier for that issuance attempt; a later renewal is a new intended operation. These are adapter requirements, not guarantees conferred by the local harness.

No token lifetime field, response envelope, or browser connection API is guessed here. Public discovery provides the exact schema and runnable examples for implementing that adapter. Review the credential lifetime and renewal behavior there before wiring the browser; the application also needs a policy for a session or membership change during an in-flight issuance request.

## Rejected decision and its valid use case

Reject the proposal to treat a successful credential refresh as sufficient proof of online presence. It conflates authorization with observation and leaves a misleading UI state precisely when a browser is recovering from an interruption. The accepted design keeps renewal ahead of expiry, checks current scope on each issuance, and reconciles membership before presenting a confident online indicator.

A direct specialist integration remains a valid alternative. The trade-off is an additional abstraction to validate: Infrai is not ideal for a team committed to a specialist's client and presence contract, because a common server interface would add another boundary to its review. Ably is a better fit for a team whose acceptance tests are organized around its documented presence lifecycle, even if that means owning another credential boundary. The common REST approach earns its place when reducing adapter and credential sprawl matters and the chosen presence semantics satisfy the room's requirements. Neither choice eliminates authorization review or the need to distinguish delivered notifications from clinical acknowledgment.

## References

- [Ably token authentication](https://ably.com/docs/auth/token)
- [Ably presence](https://ably.com/docs/presence-occupancy/presence)
- [Pusher Channels presence channels](https://pusher.com/docs/channels/using_channels/presence-channels/)
- [Firebase Realtime Database presence patterns](https://firebase.google.com/docs/database/web/offline-capabilities#section-sample)

If this credential boundary fits your system, start with the schemas and runnable examples in the [Infrai documentation](https://docs.infrai.cc).
