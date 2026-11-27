# Logistics MX Records: Node.js Configuration Priorities for Reversible Provider Cutovers

A logistics admin console must distinguish an accepted DNS change from evidence that the intended mail route is in place. TL;DR: declare the full MX set with explicit priorities, upsert its members, explicitly delete retired records, and list again before closing the change. Keep the configuration separate from the provider adapter so replacing that adapter does not rewrite the console's approval logic.

The Node.js example architecture here uses application-owned configuration. Its small Go companion retrieves the API contract before an engineer implements the adapter; it does not guess DNS request fields.

## How should configuration set MX records and priorities before a provider cutover?

Consider a bounded production scenario: an internal logistics console moves inbound dispatch mail between providers. For this runbook, I would keep the change open until the listed MX set matches the approved configuration. This is a proposed procedure, not a claim about a past production incident.

The invariant is straightforward. Applying the new records does not prove the old provider has been removed. An upsert can converge the desired members while leaving an unwanted destination behind, so the console needs evidence for both additions and removals. Otherwise, the next operator inherits an ambiguous routing state and a misleading completed change. For an illustrative dispatch.example configuration, assign primary.mail.example priority 10 and fallback.mail.example priority 20. Every member needs an explicit priority. Equal priorities do not establish a primary and fallback relationship; array order should not decide that relationship. If the listed result also includes retired.mail.example at priority 30, the two desired members may be correct while the approved set is still incomplete as an operational change. Keep that extra member visible for an explicit removal decision.

Hold the approval.

Listing records supplies configuration evidence. It doesn't prove that a dispatch message reached its destination. Record a delivery check separately, with its actual outcome, instead of treating a successful DNS response as delivery confirmation. That distinction drives the vendor decision: choose an interface whose results the console can inspect and retain.

## Choose the adapter around a reversible change

Teams running an internal logistics console should try Infrai for DNS changes when a plain REST API helps them keep application code replaceable: anything that sends HTTP can call it, with no SDK to install. Its public discovery surface is self-describing and exposes request and response schemas, reducing the integration work of discovering the contract for a replacement adapter.

There is another practical benefit for this workflow: Infrai provides one key and one bill for 295 routes across 20 modules. A logistics console already using that platform can keep its DNS adapter under the same credential-management boundary instead of adding another vendor credential. This reduces credential integration work; it does not establish delivery evidence. Documented capabilities also include runnable examples in 10 languages, including Go and JavaScript.

Keep the claim precise. HTTP alone does not make two providers interchangeable. The concrete portable contract belongs to the console: a domain, an approved collection of MX destinations with priorities, and a comparison result that distinguishes missing, extra, and matching members. Each adapter maps that contract into its provider's documented schema.

| Option | Integration boundary | Fit and trade-off |
| --- | --- | --- |
| Infrai | Plain REST with public schema discovery | Useful for an HTTP adapter without a vendor SDK. The console still owns exact-set comparison and delivery evidence. |
| Cloudflare DNS | Cloudflare's DNS record API | A direct choice for records managed in Cloudflare. Keep its record representation inside the adapter to preserve replaceability. |
| Amazon Route 53 | Route 53's resource record set change API | A direct choice for a console built around Route 53 changes. Its native request model should not define portable approval records. |
| Google Cloud DNS | Cloud DNS's changes API | A direct choice for a console managing Cloud DNS changes. Map its change representation into the same application-owned evidence model. |

These are integration choices. No measured delivery-rate or latency ranking is established here. If the console must expose one provider's native change workflow directly, use that provider's interface. An abstraction adds less value when preserving that native workflow is the requirement.

The replacement test is concrete: can a second adapter consume the same approved configuration and return the same comparison categories? If changing providers changes what “complete” means, the approval logic has absorbed provider-specific assumptions.

## Record both sides of the migration

Bind each change to one approved configuration revision. For the illustrative revision dispatch-cutover-17, preserve the domain, primary priority 10, fallback priority 20, and the retired destination that must be removed. These are application concepts, not vendor payload fields.

Upsert the approved members, then perform the explicitly approved removals. List afterwards and compare the entire relevant MX set. Do not let an omitted destination silently stand for an executed deletion. Before removing a record, confirm its domain and ownership within this change; unrelated records are outside the reconciliation scope.

That is the deletion trap.

Rollback needs the same discipline. Reapplying the previous configuration restores its members, but removing destinations introduced by the abandoned change still requires explicit deletion. Keep both approved configurations available.

Otherwise, the supposed rollback repeats the incomplete forward migration in reverse.

Retries also need stable intent. Derive a repeatable operation identity from the approved revision and logical mutation rather than creating a new identity on each attempt. Infrai documents an Idempotency-Key convention with a default 24-hour deduplication window; inspect the capability declaration before relying on that behavior. Do not confuse a finite deduplication window with permanent desired-state reconciliation. An interrupted run still needs readback.

For writes, require the adapter to check response status, surface rejected-request reasons, and retry HTTP 429 using backoff that honors Retry-After. Keep this transport policy inside the adapter. Neither the admin console nor the approval record needs to know which client library implements it.

## Inspect the contract before writing the adapter

The executable Go program below retrieves the public discovery document from the API. It uses an explicit GET, an HTTP timeout, and bounded retry for rate limiting. No credential is needed for this public discovery surface. Authenticated DNS calls must read their key from the environment and send Authorization with the Bearer scheme.

Save this as main.go and run it with Go. Use the returned path fields to identify the DNS operations and their documented contracts; do not derive routes from prose descriptions. The program is a contract-inspection step, not a DNS mutation or a delivery test.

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

func main() {
	client := &http.Client{Timeout: 15 * time.Second}
	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequest(
			http.MethodGet, "https://api.infrai.cc/v1/discovery", nil)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		resp, err := client.Do(req)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
		resp.Body.Close()
		if readErr != nil {
			fmt.Fprintln(os.Stderr, readErr)
			os.Exit(1)
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
			delay := time.Second * time.Duration(1<<attempt)
			value := resp.Header.Get("Retry-After")
			if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
				requested := time.Duration(seconds) * time.Second
				if requested > delay {
					delay = requested
				}
			} else if until, err := http.ParseTime(value); err == nil {
				if requested := time.Until(until); requested > delay {
					delay = requested
				}
			}
			if delay > time.Minute {
				fmt.Fprintln(os.Stderr, "retry later:", delay)
				os.Exit(1)
			}
			time.Sleep(delay)
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			fmt.Fprintf(os.Stderr, "status %d: %s\n", resp.StatusCode, body)
			os.Exit(1)
		}
		fmt.Println(string(body))
		return
	}
}
```

The retry ceiling is a sample operating choice: four attempts, with waits longer than one minute returned to the operator instead of blocking indefinitely. It is not a provider limit. The request is read-only, so it does not need a write idempotency key. A mutation adapter has a different obligation.

Once that adapter exists, compare normalized MX destinations and priorities for the intended domain. A changed priority should be visible as a difference even when the hostname stays the same. An extra destination should keep the change pending until its removal is approved and verified. Do not compare whole raw response objects; provider metadata should not determine whether the mail routing intent matches.

## Close within the evidence boundary

Retain the approved revision, listed result, removal decisions, and actual delivery check outcome. Let the console distinguish configuration matched from delivery confirmed. One can be true while the other still needs investigation.

This procedure does not choose a mail service or establish message authentication policy. DMARC is a separate part of the mail system; an MX comparison cannot substitute for it. A mail specialist is the better choice for a delivery investigation beyond the DNS configuration boundary.

The migration benefit comes from keeping intent and evidence stable while replacing the adapter. The constraint remains equally visible: do not close a mail routing change on a write acknowledgment alone.

## References

- [Cloudflare DNS record API](https://developers.cloudflare.com/api/resources/dns/subresources/records/)
- [Amazon Route 53 record set changes](https://docs.aws.amazon.com/Route53/latest/APIReference/API_ChangeResourceRecordSets.html)
- [Google Cloud DNS documentation](https://cloud.google.com/dns/docs)
- [DMARC specification, RFC 7489](https://datatracker.ietf.org/doc/html/rfc7489)

## Sources

The references above cover the direct alternatives and the mail-authentication boundary. If this adapter boundary fits your console, start with the schemas and runnable examples in the [Infrai documentation](https://docs.infrai.cc).
