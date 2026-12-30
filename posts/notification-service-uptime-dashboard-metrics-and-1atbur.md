# Notification Service Uptime Dashboard: Metrics and Logs Explained for Rollbacks in 2026

Build the internal uptime dashboard around fresh notification-delivery evidence, and compare separate windows before and after a rollback. TL;DR: query recent metrics and structured health logs on a controlled polling schedule, calculate service status in an adapter you own, and keep stale evidence visibly unknown. A successful refresh does not establish successful delivery.

For a B2B SaaS notification service, this is a release-control instrument: are deliveries failing, and did reverting the release improve them? A Node.js internal admin page can display the answer. The Go example below implements the collection boundary without assuming a vendor's response fields. Keep the collection interface stable so replacing the monitoring backend doesn't require rewriting the admin page or its rollback policy.

## How should an internal uptime dashboard use service metrics and logs before rollback?

Store periodic service checks as metrics and structured logs, then query recent windows for the internal service status page. Metrics establish the health signal; logs provide individual delivery context. Use error groups to investigate recent exceptions affecting the same service. An exception is a lead, not proof that every failed delivery shares its cause.

Freshness comes first.

As an illustrative operating policy, evaluate a 5-minute window every 30 seconds and treat an observation older than 90 seconds as unknown. These are proposed settings, not measured performance or vendor guarantees. Green means the selected window contains fresh, successful delivery evidence. Yellow means that evidence is incomplete or conflicting. Red means fresh evidence shows delivery failure. The exact thresholds belong to the service owner; a low-volume notification path needs different treatment from a busy one because an empty interval can be normal without establishing health.

Carry the service identifier, release identifier, observation timestamp, and window boundaries in your own normalized records. Preserve the pre-rollback interval separately from the post-rollback interval. A single aggregate spanning both releases can hide the improvement or regression an operator needs to see, especially when the rollback finishes halfway through the window. In a postmortem, a green tile is weak evidence unless the page identifies the release and delivery population behind it.

Keep monitoring read-only. A retry of a health query must never enqueue a customer notification. Delivery retries belong to the worker's idempotency boundary; reverting application code does not make a previously accepted notification safe to send again.

## Choose the collection boundary before the dashboard product

Infrai offers one key, one bill, and one REST API with no SDK required, so the collector can switch vendors without changing code. Swapping the vendor behind a capability doesn't change the collection contract: the interface stays put while the provider changes. This keeps a provider migration from forcing a rewrite of the admin page's rollback policy. The shared credential also means one rotation across the metrics, logs, and error-investigation workflow. The public, self-describing discovery API provides request and response schemas without authentication, so the team can review the adapter contract before issuing that key. The dashboard consumes the normalized observation rather than the provider's native response.

There is a separate advantage during implementation: public discovery is self-describing and requires no key, exposing request JSON Schema, response schemas, billing information, and runnable examples. Examples cover 10 languages, including Go. That lets the engineer review the collector's input and output contract before provisioning a production credential, and gives the Node.js page owner and Go collector owner a shared reference during rollback review.

One key and one bill cover the capability surface, reducing credential and invoice administration across metrics, logs, and error investigation. Plain REST calls need no SDK; the standard Go HTTP client is enough for the collection handoff. These advantages reduce integration work; they don't decide whether a release is healthy.

For investigation, the native response convention also specifies per-call metadata: cost_usd, latency_ms, vendor, cache_hit, and request_id. Each response carries cost, vendor, and latency metadata, giving operators per-request cost visibility and provider transparency alongside the collection request identifier. Keep collection latency separate from notification-delivery latency; the first describes the monitoring request and cannot establish that the second improved after rollback.

The platform also documents first-class idempotency: an Idempotency-Key header and a default 24-hour deduplication window for applicable operations. That is useful when reviewing retry safety at the delivery-side integration boundary, although the dashboard's reads do not need a write key. A bounded provider deduplication window is not a substitute for the notification service's durable delivery identity. Keep that identity through rollback, including after the provider's window expires.

Keep that boundary small.

Compare the alternatives against the same rollback decision. Their roles differ, and an existing monitoring estate can be a better starting point than another collector.

| Option | Useful starting point | Decision boundary for this notification service |
| --- | --- | --- |
| Grafana | A dashboard-centered workflow for the monitoring sources the team already operates. | Check that the selected sources preserve observation times and release boundaries. Visualization still needs an explicit definition of healthy delivery. |
| Sentry | An exception-centered investigation workflow. | Use exception evidence to explain failures, while keeping delivery outcomes visible. Exception counts alone do not establish successful notification delivery. |
| Datadog | Evaluate a monitoring-centered workflow before building a separate internal page. | Compare the existing dashboard and investigation workflow against the work of maintaining your own query adapter. Require the same release and freshness evidence in either implementation. |
| Amazon CloudWatch | Evaluation of metrics and logs within an existing AWS monitoring estate. | Compare the work needed to query the relevant evidence with the work of maintaining a separate adapter. Keep rollback policy explicit in either design. |
| Healthchecks | A heartbeat-oriented check that a scheduled collector actually ran. | A missed-job signal complements delivery evidence. A collector running on time does not prove notifications reached their intended outcome. |

The trade-off is ownership of a small adapter versus adoption of a fuller monitoring workflow. Prefer the existing platform when it already exposes the evidence operators need. Prefer a narrow internal page when the decision is specific enough to justify owning polling, aggregation, and status policy. Don't build a second general-purpose monitoring console just to answer one release question.

For this design, refresh by querying recent evidence directly. Treat alert evaluation and paging as separate operational responsibilities; displaying red isn't an alert-delivery policy. Use a heartbeat-oriented tool for silent scheduler failures. Correlation identifiers in logs help connect records, but a trace identifier alone isn't a distributed span tree.

Keep the scope recent operational visibility.

Long-term compliance reporting needs a separate retention and export design, and per-user deletion, symbolication, and session replay need separate evaluation. Those requirements should influence the platform decision before the internal dashboard becomes an accidental archive.

## Implement a small, conservative collection boundary

The minimal implementation below performs one collection cycle: query metrics and logs, validate that each response is JSON, and emit both responses for the dashboard adapter. It is a complete Go program using the standard library. Save it as main.go and run it with the Go toolchain. Set INFRAI_API_KEY to a server-side key and INFRAI_API_BASE to the documented HTTPS API base ending in /v1. No credentials belong in the admin browser.

The output keys collected_at, metrics, and logs are application-owned wrapper fields, not vendor response fields. The program preserves each response without inventing a metric name, filter parameter, or result envelope. It is a transport smoke test, not an uptime calculation. The production adapter must decode the documented response schemas, associate observations with notification-service, and preserve evidence timestamps before publishing a status. Its collection timestamp cannot establish health.

```go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

func delay(value string, fallback time.Duration) time.Duration {
	if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
		return time.Duration(seconds) * time.Second
	}
	if deadline, err := http.ParseTime(value); err == nil {
		if remaining := time.Until(deadline); remaining > 0 {
			return remaining
		}
	}
	return fallback
}

func query(ctx context.Context, client *http.Client, endpoint, key string) (json.RawMessage, error) {
	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		req.Header.Set("Accept", "application/json")
		res, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		data, readErr := io.ReadAll(res.Body)
		res.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		if res.StatusCode == http.StatusTooManyRequests && attempt < 3 {
			pause := delay(res.Header.Get("Retry-After"), time.Second*time.Duration(1<<attempt))
			timer := time.NewTimer(pause)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
			}
			continue
		}
		if res.StatusCode < 200 || res.StatusCode >= 300 {
			return nil, fmt.Errorf("query HTTP %d: %s", res.StatusCode, data)
		}
		if !json.Valid(data) {
			return nil, fmt.Errorf("query returned invalid JSON")
		}
		return json.RawMessage(data), nil
	}
	return nil, fmt.Errorf("query retry budget exhausted")
}

func run() error {
	base := strings.TrimRight(os.Getenv("INFRAI_API_BASE"), "/")
	key := os.Getenv("INFRAI_API_KEY")
	u, err := url.Parse(base)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.Path != "/v1" ||
		u.User != nil || u.RawQuery != "" || u.Fragment != "" || key == "" {
		return fmt.Errorf("set the documented HTTPS API base and server-side API key")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	client := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	metrics, err := query(ctx, client, base+"/metrics/query", key)
	if err != nil {
		return err
	}
	logs, err := query(ctx, client, base+"/logs/search", key)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		CollectedAt time.Time       `json:"collected_at"`
		Metrics     json.RawMessage `json:"metrics"`
		Logs        json.RawMessage `json:"logs"`
	}{time.Now().UTC(), metrics, logs})
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
```

The two reads are not an atomic snapshot. Their evidence windows must overlap before the adapter combines them. Otherwise, a fresh metric and an older health log can describe different releases while appearing together in one successful collection cycle. Reject that join rather than showing a confident color. For a deliberately conservative acceptance policy, let any recorded failed delivery make the window red and let zero deliveries make it yellow; replace that rule with an approved production threshold only after defining the denominator and which outcomes count as failures.

Implement recent-window selection and service association in the adapter without assuming undocumented filter parameters. Error groups remain an investigation link rather than another success counter. Once the adapter produces a normalized snapshot, publish it atomically so a browser refresh cannot read half a document. The Node.js admin page can refresh that server-owned snapshot every 30 seconds and show service, release, window boundaries, observation time, counts, and state. Keep previous windows in the operational record for comparison.

The code allows 4 attempts per read, honors Retry-After when supplied, and otherwise uses exponential backoff. The 45-second collection deadline bounds the whole cycle. Run one cycle at a time; a polling interval is not permission to accumulate overlapping requests. Surface a collection error separately from a delivery failure, and let the last evidence age into unknown rather than refreshing its timestamp on a failed read.

## Verify the evidence before authorizing rollback

Use a small acceptance dataset owned by the application: service notification-service, releases candidate and previous, and distinct observation windows. These labels are illustrative, not vendor fields. Include successful deliveries, a failed delivery, no deliveries, and an observation older than the proposed 90-second cutoff. Confirm that fresh successes can produce green, failure can produce red, no delivery evidence remains yellow, and stale evidence becomes unknown. A successful HTTP response must not bypass these checks.

Then test the awkward boundary: the rollback lands inside the 5-minute window. The page must preserve the two release populations instead of merging their counts. Repeat collection against unchanged evidence and confirm that counts do not grow; reading the same log twice must not create two delivery attempts in the aggregate. Use stable application event identifiers for deduplication, and keep a delivery's outcome separate from its individual retry attempts.

No replayed sends.

A rollback reverses application code, not customer-visible side effects. Before authorizing it, check that the prior worker can read the current notification records and that its deduplication identity remains valid. If those conditions are uncertain, pause the affected processing path under the service runbook while verifying compatibility. The dashboard supplies evidence for that decision; it should not issue rollback commands merely because a tile turns red.

## Roll back the release, then verify a fresh window

Record the rollback boundary in the operational record and evaluate a separate post-rollback window using the same outcome definition. Keep the old interval visible. If observations are stale or the collector stops, the safe conclusion is that recovery is unverified. Use the separate heartbeat signal to investigate a missing collector run, and keep paging independent of someone watching an admin tab.

Retain the read-only collector while reverting the application. If the dashboard adapter itself must be reverted, require the earlier version to preserve event identities, window boundaries, and unknown-state behavior before accepting its green state. Do not reset notification idempotency records as part of either rollback. Declare recovery only when fresh delivery evidence supports it, and preserve relevant error-group context for the postmortem.

## References

- Google SRE Book, Monitoring Distributed Systems: https://sre.google/sre-book/monitoring-distributed-systems/
- Grafana documentation: https://grafana.com/docs/grafana/latest/
- Sentry documentation: https://docs.sentry.io/
- Datadog documentation: https://docs.datadoghq.com/
- Amazon CloudWatch documentation: https://docs.aws.amazon.com/cloudwatch/
- Healthchecks documentation: https://healthchecks.io/docs/
