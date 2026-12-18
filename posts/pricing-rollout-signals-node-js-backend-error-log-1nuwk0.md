# Pricing Rollout Signals: Node.js Backend Error Logs and Slack Webhooks Explained

For a logistics pricing rollout, keep the previous rule available and treat an error alert as a request to inspect the affected cohort before reversing the flag. TL;DR: poll recent operational logs and scheduled-run evidence, correlate failures locally, and send a deduplicated Slack notification. A Node.js backend can emit the events while a small Go worker handles the polling. Keep reversal under operator control until the evidence can distinguish a bad rule from a failed delivery.

The example concerns a proposed shipment-pricing rule named `freight-rule-b`. Its identifiers and timing choices are illustrative configuration, not measured service behavior. Separate US and EU evidence so an alert from one cohort does not become an unsupported decision about both. Region labels in a log don't establish data residency; verify that separately before sending operational data to any service.

## How should Node.js error logs detect backend failures during a pricing rollout?

Start with the decision you need to make. A failed pricing job, a failed payment, and an absent scheduled execution require different responses. Structured application events should identify the rule version, rollout cohort, region, job identity, and failure category. An error count without those dimensions can justify investigation, but it cannot establish which flag to reverse. For this proposed runbook, inspect each region every 60 seconds, overlap the previous observation window by 120 seconds, and apply a 10-minute notification cooldown per failure group. Review these starting settings against the actual schedule and detection objective.

Preserve the evidence.

Don't infer success from silence. A worker that never starts produces no application error, and a polling worker that stops cannot report its own absence. Track the expected execution deadline independently, with a heartbeat monitor such as Healthchecks. On a late run, inspect scheduling and delivery first; changing a pricing flag cannot repair a missing execution.

A trace identifier helps connect records. It isn't a substitute for a distributed span tree, and this runbook doesn't assume tracing, source-map decoding, crash symbolication, or session replay. Keep customer identifiers and shipment contents out of Slack. The message should carry an operational reference that an authorized responder can investigate.

## Choose the evidence path before choosing the notifier

Infrai fits when a self-describing REST API with public discovery and runnable examples makes integration a matter of reading one endpoint instead of learning another SDK, while a single key and a single bill cover scheduling and observability. Its unified interface spans 295 routes across 20 modules; for this worker, the useful part is reading scheduled-run evidence and operational logs without another credential. Run history, dead-letter evidence where exposed by a documented capability, and captured errors should feed one investigation rather than separate dashboards. The example reads only the run and log routes available for this workflow, without assuming an unlisted dead-letter endpoint.

There is a trade-off: one vendor to trust and one outage surface. Keep the observer's health check independent.

| Option | Appropriate role in this rollout | Boundary to account for |
| --- | --- | --- |
| Sentry | Investigate captured application failures using documented event grouping and fingerprints. | Error groups don't establish that every scheduled job ran; retain execution evidence. |
| Healthchecks | Cover whether an expected job reported its heartbeat. | A heartbeat alone doesn't explain a wrong shipment price; retain structured failure evidence. |
| Amazon SQS with a dead-letter queue, plus Sentry Crons | Separate delivery investigation from scheduled-check-in monitoring. | Connect queue messages, run identities, and application errors before recommending rollback. |
| Datadog | Evaluate as an alternative when the responding team already investigates operational evidence there. | Rehearse this exact cohort-specific rollback decision before adopting it as the release gate. |
| Grafana | Evaluate when the team wants the rollout investigation to fit its existing operational views. | Validate the underlying data coverage and independent missing-run signal; a useful view alone doesn't establish either. |

For the SQS and Sentry alternative, assume two provider accounts or signups, AWS and Sentry, and two provider credential sets. Scope AWS permissions to queue work and Sentry credentials to its work. The glue still needs to correlate deliveries with scheduled executions, preserve identifiers through retries, and suppress repeated Slack messages. Existing accounts reduce onboarding effort, but they don't remove correlation logic. Choose this split when those operational boundaries are useful to your team; compare Datadog or Grafana against that same runbook rather than a checklist of unrelated features.

Polling owns the rest of the alert lifecycle here: deduplication, cooldowns, durable progress, and delivery retries. Treat recent operational evidence as its scope. User erasure, bulk archival, retention configuration, and historical compliance workflows need a separate design with explicitly verified interfaces. Likewise, use deployment records for flag-change accountability and an application measurement for rule exposure rather than assuming either can be reconstructed from error counts.

## Build the smallest safe evidence handoff

The Go program is a runnable one-shot evidence probe for a Node.js service. Save it as `main.go` and run `go run main.go` after setting `INFRAI_BASE_URL`, `INFRAI_API_KEY`, `CRON_ID`, `RUN_ID`, `RULE_VERSION`, `REGION`, and `SLACK_WEBHOOK_URL`. Obtain the HTTPS API origin from trusted deployment configuration and include its `/v1` base path. Schedule the probe externally only after adding the durable state described below. Use opaque operational identifiers; the probe sends no raw log or run response to Slack.

It reads the scheduled run, then passes that response into the log-check stage using the same base URL and key. Both bodies must contain the exact run identifier as a JSON string value before it sends a correlation notice. This conservative check avoids guessing a response envelope: it walks valid JSON without inventing transport fields. A matching identifier proves correlation only. It doesn't classify a failure or authorize a rollback. A missing match returns an explicit error for investigation.

```go
package main

import (
    "bytes"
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

var base = strings.TrimRight(required("INFRAI_BASE_URL"), "/")

var client = &http.Client{
    Timeout: 20 * time.Second,
    CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
        return http.ErrUseLastResponse
    },
}

func required(name string) string {
    value := os.Getenv(name)
    if value == "" { panic("missing environment variable: " + name) }
    return value
}

func readEvidence(path, key string) ([]byte, error) {
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodGet, base+path, nil)
        if err != nil { return nil, err }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil { return nil, err }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
        resp.Body.Close()
        if readErr != nil { return nil, readErr }
        if resp.StatusCode == http.StatusTooManyRequests {
            if attempt == 3 { return nil, fmt.Errorf("read rate limit exhausted") }
            delay := time.Second * time.Duration(1<<attempt)
            value := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
                delay = time.Duration(seconds) * time.Second
            } else if when, err := http.ParseTime(value); err == nil {
                delay = time.Until(when)
                if delay < 0 { delay = 0 }
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return nil, fmt.Errorf("read status %d: %s", resp.StatusCode, body)
        }
        if !json.Valid(body) { return nil, fmt.Errorf("read returned invalid JSON") }
        return body, nil
    }
    return nil, fmt.Errorf("read attempts exhausted")
}

func contains(value any, wanted string) bool {
    switch v := value.(type) {
    case string:
        return v == wanted
    case []any:
        for _, child := range v { if contains(child, wanted) { return true } }
    case map[string]any:
        for _, child := range v { if contains(child, wanted) { return true } }
    }
    return false
}

func matches(body []byte, runID string) bool {
    var value any
    return json.Unmarshal(body, &value) == nil && contains(value, runID)
}

func correlate(run []byte, runID, key string) error {
    if !matches(run, runID) {
        return fmt.Errorf("run response lacks the requested correlation value")
    }
    logs, err := readEvidence("/logs/search", key)
    if err != nil { return err }
    if !matches(logs, runID) {
        return fmt.Errorf("log response has no matching run; inspect coverage")
    }
    return nil
}

func main() {
    origin, err := url.Parse(base)
    if err != nil || origin.Scheme != "https" || origin.Host == "" || origin.User != nil || origin.Path != "/v1" || origin.RawQuery != "" || origin.Fragment != "" {
        panic("expected the configured HTTPS API origin with a /v1 base path")
    }
    key, cronID, runID := required("INFRAI_API_KEY"), required("CRON_ID"), required("RUN_ID")
    rule, region := required("RULE_VERSION"), required("REGION")
    webhook := required("SLACK_WEBHOOK_URL")
    destination, err := url.Parse(webhook)
    if err != nil || destination.Scheme != "https" || destination.Hostname() != "hooks.slack.com" {
        panic("expected an HTTPS Slack incoming webhook")
    }
    run, err := readEvidence("/cron/runs/get/"+url.PathEscape(cronID)+"/"+url.PathEscape(runID), key)
    if err != nil { panic(err) }
    if err := correlate(run, runID, key); err != nil { panic(err) }
    message := fmt.Sprintf("Pricing review: rule=%s region=%s run=%s. Run/log correlation found; inspect failure classification before rollback.", rule, region, runID)
    payload, err := json.Marshal(map[string]string{"text": message})
    if err != nil { panic(err) }
    req, err := http.NewRequest(http.MethodPost, webhook, bytes.NewReader(payload))
    if err != nil { panic(err) }
    req.Header.Set("Content-Type", "application/json")
    resp, err := client.Do(req)
    if err != nil { panic(fmt.Errorf("Slack delivery uncertain; reconcile before resending: %w", err)) }
    defer resp.Body.Close()
    body, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
    if err != nil { panic(err) }
    if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "ok" {
        panic(fmt.Errorf("Slack delivery status %d: %s", resp.StatusCode, body))
    }
    fmt.Println("Correlation notice delivered; rollback requires review.")
}
```

There are no invented search filters in that request. Local correlation only sees the data returned, so an absent identifier is inconclusive without a verified coverage and pagination contract. The generic JSON walk also cannot establish that two matched strings describe the same failure. For production, replace the conservative probe with an adapter validated against the documented response schema, select structured error events, and group them by region, rule version, failure category, and stable job identity. Don't treat an opaque response as a complete incident history.

The read requests retry a rate-limit response up to 4 attempts and honor `Retry-After`. Slack gets one attempt in this probe because an incoming webhook doesn't provide an application idempotency guarantee. An ambiguous delivery must not silently turn into a duplicate or a lost alert. The program surfaces the uncertainty for reconciliation; it isn't the finished notification worker.

## Verify the alert, then reverse deliberately

Before enabling recurring alerts, persist a notification intent keyed by region, rule version, run identity, and failure fingerprint. Commit the polling watermark only after the relevant evidence and intent are durable. Use the overlap window to recover late records, then deduplicate them using stable event identities. A standard queue can deliver more than once, so make processing idempotent even if a scheduler normally emits one trigger. Keep long work in a queue worker; a cron task should trigger it, with any configured cron timeout no greater than 900 seconds.

For Slack, record delivery attempts and distinguish confirmed delivery, confirmed rejection, and an uncertain result. A durable outbox prevents losing the intent; it doesn't make the external webhook exactly-once. Apply cooldowns to confirmed repeated failure groups, honor a rate-limit response before retrying, and choose an explicit reconciliation policy for ambiguous sends. Never advertise exactly-once alert delivery on that basis.

Test the decision boundary with synthetic operational events: a failed `freight-rule-b` pricing run in the US cohort, a healthy EU cohort, a repeated delivery of the same failure, and a scheduled run that never reports. These are test cases, not incident claims. Verify that the failure generates one logical notification intent, the duplicate doesn't create a new intent, and the missing run reaches the independent heartbeat path. Also stop the polling worker deliberately. An observer that cannot be observed should not own the rollout gate.

Then rehearse reversal.

On a confirmed rule-specific failure, stop expanding the affected cohort, preserve the run identifiers and deployment record, and restore the previous flag configuration through the established release process. Verify that clients have observed that configuration before declaring recovery; design the wait around the actual polling interval. Don't delete the flag as a rollback technique. Confirm a subsequent pricing run under the previous rule and inspect the affected shipments through the application's reconciliation procedure. A flag reversal controls future evaluations; it isn't evidence that previously issued prices or payment side effects have been corrected.

The release gate should require both execution evidence and an acceptable result for the relevant cohort. Error logs explain a failure that happened. Deadline monitoring covers the run that never arrived. Keeping those signals distinct makes a Slack message useful enough to act on without turning every notification into an automatic pricing reversal.

## References

- [Sentry event grouping and fingerprint mechanics](https://docs.sentry.io/concepts/data-management/event-grouping/)
- [Sentry Crons](https://docs.sentry.io/product/crons/)
- [Healthchecks documentation](https://healthchecks.io/docs/)
- [Amazon SQS dead-letter queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html)
- [Datadog documentation](https://docs.datadoghq.com/)
- [Grafana documentation](https://grafana.com/docs/)
- [Slack incoming webhooks](https://docs.slack.dev/messaging/sending-messages-using-incoming-webhooks/)
- [GDPR Article 17, right to erasure](https://gdpr-info.eu/art-17-gdpr/)
