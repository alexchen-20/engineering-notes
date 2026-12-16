# Budget Structured Logging Platform: How to Compare 2 SaaS Cohorts

Choose a budget structured logging platform for a Next.js SaaS by comparing distinct logical job outcomes across tenant cohorts and accounting for missing completions. A retry must not become another experimental observation. For a developer tools SaaS, a platform that makes duplicate delivery look like extra adoption can produce a convincing answer to the wrong question.

TL;DR: For a Next.js SaaS choosing budget structured logging, start with consistent JSON across server actions, API routes, auth failures, and background jobs. Compare Sentry Logs, Axiom, Logtail, and a hosted logs API against a replayable cohort fixture. Prefer richer debugging workflows when those are the requirement; choose a narrower log service when event reconstruction is enough. Treat missing jobs as a separate monitoring problem.

## How should a SaaS compare structured logging platforms for cohort experiments?

Suppose a developer tools team is testing a new background analysis workflow across two tenant cohorts. The experiment asks whether eligible analysis jobs finish successfully. Log volume cannot answer that question: one logical job can emit a start event, several retry messages, and a completion. A tenant with more retries can therefore appear more active while getting worse results. Keep the unit of observation explicit before looking at dashboards, because a clean visualization cannot repair the wrong denominator.

Count logical outcomes.

Use a synthetic acceptance fixture, not a claimed production measurement: cohort A has 2 expected jobs and cohort B has 2. A duplicate completion arrives for A, one B job fails, and another B job never reports a terminal event. This tiny fixture separates three problems that an aggregate success count would blur: duplicate delivery, an observed failure, and silence.

Define a logical job key upstream and keep it stable across retries. Include the cohort assigned to that job; do not reconstruct historical membership from today's flag assignment. A trace ID helps correlate messages, but it does not replace the job key or establish experimental eligibility. In particular, a request can be retried under a different trace while still representing the same business operation.

This is an operational comparison, not a causal inference result. Cohort assignment, unequal tenant activity, and the observation window still need an experiment design. For this fixture, every expected job has equal weight; a real tenant-level question might instead require computing a rate per tenant before comparing cohorts.

## Choose the investigation workflow before the platform

The useful comparison axis is signal quality versus investigation effort. Keep the same fixture and the same acceptance criteria for each candidate. Do not interpret a vendor's ability to accept JSON as evidence that your cohort accounting is correct.

| Option | Where to start the comparison | Boundary to check before choosing |
| --- | --- | --- |
| Sentry Logs | Favor this candidate when the investigation also needs the richer debugging workflow associated with Sentry. | Replay the job fixture and verify that logical-job counting remains explicit; error investigation and experiment accounting answer different questions. |
| Axiom | Favor this candidate when exploring structured event data is central to the investigation. | Test how the team expresses the expected-job denominator and deduplication rule, rather than accepting a raw event count. |
| Logtail / Better Stack Logs | Include this candidate for a log-centered operational workflow. | Confirm the desired debugging integrations in its documentation and test the same missing-completion case. |
| Hosted logs API | Consider this when consistent application events and correlation are sufficient. | Budget engineering time for the comparison logic and any monitoring outside log search. |

Infrai fits that last case with a single API key and unified billing across backend services. Its self-describing API exposes public discovery with request and response schemas and runnable examples in 10 languages. This is a plain REST API: no SDK required. Wiring a capability starts with reading its description; one credential across services also reduces the credentials to manage alongside logging. That administrative benefit never substitutes for a stable logical-job key in the experiment. The scope is application logs: correlate embedded trace_id and span_id values, and use separate tools for distributed trace queries, source map deobfuscation, crash symbolication, and session replay. Threshold alerts and notification routing need a separate polling-based integration; a Healthchecks-style heartbeat service covers jobs that never run. Keep personal data out of these events: user-specific deletion, bulk export or subscription, and configurable retention are not controls to assume for this choice.

Those boundaries matter more than an attractive headline price. There is no measured performance or cost winner in this note. A team that routinely starts from a frontend exception should give debugging depth more weight than a team reconstructing queue outcomes from JSON.

## Implement the safe counting rule

Start with a read-only search snapshot. Configure LOGS_API_BASE_URL with the deployment's documented API base URL, including its version prefix, and supply INFRAI_API_KEY through the environment. Save this program as snapshot.go and run `go run snapshot.go`. It makes no assumptions about undocumented cohort filters or response fields: inspect the returned JSON against discovery before adapting it to your application-owned event schema.

```go
package main

import (
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

func run() error {
    base := strings.TrimRight(os.Getenv("LOGS_API_BASE_URL"), "/")
    key := os.Getenv("INFRAI_API_KEY")
    if !strings.HasPrefix(base, "https://") || key == "" {
        return fmt.Errorf("set an HTTPS LOGS_API_BASE_URL and INFRAI_API_KEY")
    }
    client := &http.Client{
        Timeout: 20 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequest(http.MethodGet, base+"/logs/search", nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        data, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            delay := time.Second * time.Duration(1<<attempt)
            retryAfter := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
                delay = time.Duration(seconds) * time.Second
            } else if deadline, err := http.ParseTime(retryAfter); err == nil {
                delay = time.Until(deadline)
                if delay < 0 {
                    delay = 0
                }
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("search status %d: %s", resp.StatusCode, data)
        }
        if len(data) == 4<<20 {
            return fmt.Errorf("snapshot reached the local size limit; narrow the collection plan")
        }
        _, err = os.Stdout.Write(data)
        return err
    }
    return fmt.Errorf("search retry budget exhausted")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

This example performs a read, so retries cannot duplicate writes. It attempts at most 3 requests and honors Retry-After for rate limiting. The HTTP timeout is 20 seconds; the response guard is 4 MiB. Both are local example choices, not service limits. A returned snapshot is not proof of complete coverage: reconcile it with the expected-job record before using it to make a rollout decision.

First, define the expected jobs from the experiment's eligibility record. Then reduce terminal events by logical job key. Finally, compare expected jobs with terminal outcomes. The program below performs those steps locally so its behavior can be checked independently of any vendor's query syntax. Its structs are an application-owned fixture, not an ingestion payload or a promise about search parameters.

Save it as cohort_check.go and run `go run cohort_check.go` with Go installed. It uses only the standard library. Each emitted JSON summary is a synthetic result for one cohort.

```go
package main

import (
    "encoding/json"
    "fmt"
    "os"
)

type Job struct {
    ID     string
    Cohort string
}

type Event struct {
    JobID   string
    Cohort  string
    Outcome string
}

type Summary struct {
    Cohort    string `json:"cohort"`
    Expected  int    `json:"expected"`
    Succeeded int    `json:"succeeded"`
    Failed    int    `json:"failed"`
    Missing   int    `json:"missing"`
}

func summarize(jobs []Job, events []Event) ([]Summary, error) {
    expected := make(map[string]Job)
    for _, job := range jobs {
        if job.ID == "" || job.Cohort == "" {
            return nil, fmt.Errorf("empty job identity or cohort")
        }
        if _, exists := expected[job.ID]; exists {
            return nil, fmt.Errorf("duplicate expected job %q", job.ID)
        }
        expected[job.ID] = job
    }

    terminal := make(map[string]string)
    for _, event := range events {
        job, exists := expected[event.JobID]
        if !exists || job.Cohort != event.Cohort {
            return nil, fmt.Errorf("unmatched job or cohort: %q", event.JobID)
        }
        if event.Outcome != "success" && event.Outcome != "failure" {
            return nil, fmt.Errorf("invalid terminal outcome for %q", event.JobID)
        }
        if prior, exists := terminal[event.JobID]; exists && prior != event.Outcome {
            return nil, fmt.Errorf("conflicting terminal outcomes for %q", event.JobID)
        }
        terminal[event.JobID] = event.Outcome
    }

    byCohort := make(map[string]*Summary)
    order := []string{}
    for _, job := range jobs {
        summary, exists := byCohort[job.Cohort]
        if !exists {
            summary = &Summary{Cohort: job.Cohort}
            byCohort[job.Cohort] = summary
            order = append(order, job.Cohort)
        }
        summary.Expected++
        switch terminal[job.ID] {
        case "success":
            summary.Succeeded++
        case "failure":
            summary.Failed++
        default:
            summary.Missing++
        }
    }
    result := make([]Summary, 0, len(order))
    for _, cohort := range order {
        result = append(result, *byCohort[cohort])
    }
    return result, nil
}

func main() {
    jobs := []Job{{"a1", "A"}, {"a2", "A"}, {"b1", "B"}, {"b2", "B"}}
    events := []Event{
        {"a1", "A", "success"},
        {"a1", "A", "success"},
        {"a2", "A", "success"},
        {"b1", "B", "failure"},
    }
    summaries, err := summarize(jobs, events)
    if err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
    encoder := json.NewEncoder(os.Stdout)
    for _, summary := range summaries {
        if err := encoder.Encode(summary); err != nil {
            fmt.Fprintln(os.Stderr, err)
            os.Exit(1)
        }
    }
}
```

The duplicate success overwrites the same map entry. It cannot create another successful job. Conflicting terminal outcomes stop the comparison instead of silently selecting whichever message happened to arrive last. This is deliberately conservative: define whether failure means an exhausted logical job or a failed attempt before adapting the reducer. Attempt failures belong in diagnostic events if the job can still finish successfully.

The trade-off is memory and scope. This reducer holds the expected jobs and outcomes in memory and demonstrates one bounded observation window. It isn't a durable consumer or a log collector. A production reducer needs persistent uniqueness for its logical keys, explicit window closure, and a late-arrival policy. Making the reducer idempotent also does not make the underlying job's side effects idempotent; the worker needs its own business-operation guard.

## Verify the result, then define the rollback

The baseline output should give A an expected count of 2 with 2 successes and no missing outcomes. B should have an expected count of 2, no successes, 1 failure, and 1 missing outcome. The missing job stays in the denominator. Counting only jobs that wrote a terminal log would hide the silence.

Replay the fixture in each candidate platform before comparing real cohorts. Repeating the a1 success must leave the summary unchanged. Changing that duplicate to a failure must make the local program exit with a conflict. Adding a terminal event for an unknown job must also fail validation. These mutations are acceptance checks, not benchmarks, and the same reducer can serve as the reference result when checking a platform's aggregation.

Pause the decision.

For the actual experiment, select a completion deadline from the job's operating contract and record it with the comparison window. Before that deadline, missing means pending. After it, investigate eligibility records, queue execution, and heartbeat evidence; absence from a log query alone cannot identify which part stopped. Avoid turning tenant or job identifiers into unbounded metric label values when adding monitoring. Keep detailed identifiers in the event stream and use bounded dimensions for aggregate instrumentation.

If expected jobs cannot be reconciled or terminal outcomes conflict, stop promotion of the experimental workflow and retain the previously accepted assignment through the application's normal release mechanism. Preserve the window and synthetic fixture for investigation. Repair instrumentation, rerun the comparison, and require consistent counts before making a new rollout decision. Do not silently rewrite the denominator to make the graph look healthy.

## References

- [Sentry Logs](https://docs.sentry.io/product/explore/logs/)
- [Axiom documentation](https://axiom.co/docs)
- [Better Stack Logs documentation](https://betterstack.com/docs/logs/)
- [Healthchecks documentation](https://healthchecks.io/docs/)
- [Prometheus instrumentation practices, including cardinality guidance](https://prometheus.io/docs/practices/instrumentation/)
- [GDPR Article 17, right to erasure](https://gdpr-info.eu/art-17-gdpr/)
