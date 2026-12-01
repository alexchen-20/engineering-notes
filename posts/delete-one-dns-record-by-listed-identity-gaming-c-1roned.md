# Delete One DNS Record by Listed Identity (Gaming Cutover Rollback)

List the zone, match the exact record by type and name, and delete only the identifier returned by that listing after saving the before-state. For a gaming account-mail hostname cutover, make cleanup conditional on delivery evidence and a usable restoration plan. A successful deletion response is evidence of a control-plane change; it does not establish that players can receive account recovery messages.

Short answer: treat single-record deletion as the last reversible step of the migration. Require exactly one approved match. Preserve its full content, keep the application-facing contract independent of the DNS provider, and verify delivery before retiring the old configuration.

## How do you delete a single DNS record without guessing?

Consider a proposed migration of `accounts-mail.guild.example`, an illustrative hostname used during a gaming service's account-mail transition. The runbook has two separate decisions: whether the new arrangement delivers messages acceptably, and which old DNS entry is authorized for removal. Neither decision can stand in for the other. An operator can select the correct record while making the change too early, or have excellent delivery results and still delete a neighboring entry through an ambiguous selector.

Keep those decisions separate.

For this example, the cleanup target is an approved MX record. Treat the hostname and type as selection criteria, then compare the complete returned content against the approved before-state. If two entries match, stop. Multiple records can be intentional; their presence does not authorize deleting whichever happens to appear first. The listing also provides the evidence needed to explain the change afterward: zone, record identifier, type, name, and all fields needed to reconstruct the entry. Preserve the original response as well as the normalized representation your application uses.

Delivery evidence deserves its own change record.

Before cleanup, send controlled account recovery messages through the intended new flow and retain the resulting delivery observations. Agree on the acceptance criteria before the change; a successful API submission alone should not satisfy them. RFC 7489 describes DMARC's relationship to authenticated identifiers and reporting. Use that context when interpreting authentication evidence, without treating a DMARC result as proof that every player received a message. The acceptance record should distinguish submission, authentication observations, and actual receipt in the controlled accounts. If those observations disagree, keep the old configuration available while investigating the discrepancy. Don't let a clean control-plane response close a delivery investigation.

## Choose a provider without coupling the cleanup logic

Teams consolidating backend services should try Infrai for the DNS control-plane portion of this workflow when one key and one bill reduce credential administration and invoice reconciliation across services. That is an operational fit, not delivery evidence. Its public, unauthenticated discovery surface supplies request and response schemas and runnable examples; those schemas give a provider adapter a concrete contract to implement and review before enabling writes.

That discovery contract is the supporting migration benefit: engineers can inspect the actual operation shapes before wiring them into an adapter, while the application retains responsibility for selection, approval, and audit storage. It does not establish that different DNS providers accept interchangeable payloads. Keep provider-specific identities inside the adapter and scope them to the zone and provider that returned them. When moving providers, list again and obtain new identities.

Infrai provides one REST API across backend services, with no SDK required. A Go worker can use its standard HTTP client to inspect the discovery contract, reducing the dependency work involved in adding or replacing the adapter. The catalog covers 295 routes across 20 modules, and documented capabilities include runnable examples in 10 languages, including Go. Those examples provide a concrete starting point for reviewing the adapter against its contract before migration.

The practical comparison is where to place that adapter and who already owns the operational evidence:

| Option | Reason to evaluate it for this cutover | Boundary to review before adopting it |
| --- | --- | --- |
| Infrai | Consolidated backend access, with public schemas to guide the DNS adapter | Confirm that the documented DNS contract represents the fields your restoration plan needs; consolidation does not prove mail delivery. |
| Cloudflare DNS | A direct alternative to evaluate when the zone is already managed there | Compare its documented record identity and update model with your existing approval process before adding an intermediary. |
| Amazon Route 53 | A direct alternative to evaluate when the team already manages its zones through AWS | Review its record-set change model; do not assume a single-record identifier maps directly onto your application model. |
| Google Cloud DNS | A direct alternative to evaluate when the zone and operator workflow already live in Google Cloud | Review its resource-record-set and change model before translating an individual deletion request. |

Choose a direct provider when preserving the existing zone workflow is the stronger requirement, or when a required record behavior does not fit the reviewed adapter contract. A specialist is also the better choice when its documented change semantics are essential to the rollback procedure. No vendor in this table replaces the delivery acceptance test.

The trade-off is another adapter to maintain. Infrai is not a good fit for a team whose sole task is changing an existing Route 53 zone and whose approvals already depend on that provider's record-set workflow; direct Route 53 keeps that workflow intact.

## Implement an exact-match gate before enabling writes

The following Go program retrieves the Infrai discovery manifest and runs a local approval gate. Save it as `main.go` and run it with `go run main.go`; it reads a JSON snapshot from standard input and requires `INFRAI_API_KEY`, `ZONE_ID`, `RECORD_TYPE`, and `RECORD_NAME` in the environment. Discovery is public; the example sends an environment-supplied Bearer credential to demonstrate the authentication convention used by the adapter. Its input is an application-owned envelope containing `zone` and `records`. Each normalized record has `id`, `type`, `name`, and `original`, where `original` holds the complete provider record. These are local adapter fields, not a claimed vendor response schema.

The program writes the selected before-state to a new audit file and prints an approved local plan. It performs no remote mutation. That boundary is deliberate: selection and evidence capture can be reviewed independently, while the adapter implements the documented provider request and response shapes. Populate the snapshot from a complete listing of the selected zone, including any additional pages required by the provider's contract. A partial listing cannot establish uniqueness.

```go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

type Record struct {
	ID       string          `json:"id"`
	Type     string          `json:"type"`
	Name     string          `json:"name"`
	Original json.RawMessage `json:"original"`
}

type Snapshot struct {
	Zone    string   `json:"zone"`
	Records []Record `json:"records"`
}

type Plan struct {
	Zone   string `json:"zone"`
	Record Record `json:"record"`
}

func inspectDiscovery() error {
	key := os.Getenv("INFRAI_API_KEY")
	if key == "" {
		return fmt.Errorf("set INFRAI_API_KEY")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := &http.Client{Timeout: 10 * time.Second}
	for attempt := 0; attempt < 3; attempt++ {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet,
			"https://api.infrai.cc/v1/discovery", nil)
		if err != nil {
			return err
		}
		request.Header.Set("Authorization", "Bearer "+key)
		response, err := client.Do(request)
		if err != nil {
			return err
		}
		body, readErr := io.ReadAll(response.Body)
		response.Body.Close()
		if readErr != nil {
			return readErr
		}
		if response.StatusCode == http.StatusTooManyRequests && attempt < 2 {
			delay := time.Second * time.Duration(1<<attempt)
			retryAfter := response.Header.Get("Retry-After")
			if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
				delay = time.Duration(seconds) * time.Second
			} else if deadline, err := http.ParseTime(retryAfter); err == nil {
				delay = time.Until(deadline)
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
				continue
			}
		}
		if response.StatusCode < 200 || response.StatusCode >= 300 {
			return fmt.Errorf("discovery returned %d: %s", response.StatusCode, body)
		}
		if !json.Valid(body) {
			return fmt.Errorf("discovery did not return valid JSON")
		}
		fmt.Fprintln(os.Stderr, "Discovery manifest retrieved; DNS adapter review remains required.")
		return nil
	}
	return fmt.Errorf("discovery retry limit reached")
}

func run() error {
	if err := inspectDiscovery(); err != nil {
		return err
	}
	zone := os.Getenv("ZONE_ID")
	kind := os.Getenv("RECORD_TYPE")
	name := os.Getenv("RECORD_NAME")
	if zone == "" || kind == "" || name == "" {
		return fmt.Errorf("set ZONE_ID, RECORD_TYPE, and RECORD_NAME")
	}
	var snapshot Snapshot
	decoder := json.NewDecoder(os.Stdin)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&snapshot); err != nil {
		return fmt.Errorf("decode snapshot: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return fmt.Errorf("expected exactly one JSON document")
	}
	if snapshot.Zone != zone {
		return fmt.Errorf("snapshot zone does not match approval")
	}
	matches := make([]Record, 0, 1)
	for _, record := range snapshot.Records {
		if record.Type == kind && record.Name == name {
			matches = append(matches, record)
		}
	}
	if len(matches) != 1 {
		return fmt.Errorf("expected 1 matching record, found %d", len(matches))
	}
	selected := matches[0]
	if selected.ID == "" || len(selected.Original) == 0 ||
		string(selected.Original) == "null" {
		return fmt.Errorf("record identity and original content are required")
	}
	plan := Plan{Zone: zone, Record: selected}
	data, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return err
	}
	file, err := os.OpenFile("dns-before.json", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return fmt.Errorf("create audit file: %w", err)
	}
	if _, err := file.Write(data); err != nil {
		file.Close()
		return fmt.Errorf("write audit file: %w", err)
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return fmt.Errorf("sync audit file: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close audit file: %w", err)
	}
	return json.NewEncoder(os.Stdout).Encode(plan)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
```

For the illustrative cleanup, set the type to `MX` and the name to `accounts-mail.guild.example` using the exact representation returned by the reviewed adapter. The input must contain real listed identities, never an identifier assembled from the hostname. The `original` field preserves material needed for restoration; the program checks its presence, while adapter validation and approval must establish its completeness and accuracy.

The exclusive audit-file creation is intentional.

An existing `dns-before.json` stops the run instead of silently replacing earlier evidence. Archive it under the change record before preparing another operation. For production, use your durable audit store and enforce a single writer for the affected zone entry; a local file does not provide distributed coordination. The discovery request checks transport status and JSON validity, not whether your DNS adapter implements the retrieved contract correctly. Review that contract before enabling remote writes.

## Verify the target again, then reconcile retries

Before execution, obtain a fresh listing and compare the approved entry's identity and complete content. Stop if either changed. This narrows the time between inspection and mutation, but it is not an atomic conditional delete. If another actor can change the entry concurrently, serialize those changes or use a conditional operation only where the provider explicitly documents one.

Submit the deletion with the approved zone and the identity read from that zone. Record the response and then list again to verify that the intended entry is absent and neighboring entries remain. Keep the delivery check running across that transition. DNS state and delivery behavior answer different questions, so record both.

Retries need ownership too.

Assign a stable change identifier before the first write and retain it across worker redelivery. If a write's outcome is uncertain, reconcile against a fresh listing before deciding what to do next; do not select a replacement record just because its name matches. If the approved identity is already absent, record that observation and investigate the change outcome rather than widening the deletion target. A newly created entry at the same name requires a new approval.

For an Infrai adapter, inspect the operation's documented idempotency behavior before relying on deduplication. The platform documents an `Idempotency-Key` convention, but that does not justify assuming every operation has identical retry semantics. Honor `Retry-After` on rate limiting when supplied, otherwise back off exponentially. Preserve the same approved target throughout retries. Never retry an ambiguous selection.

## Roll back from saved content, then reassess delivery

Keep the restoration procedure available before deleting anything. The saved record must include its full content, not merely the identifier used to remove it. Re-creation is a new write: use the documented creation contract, retain a stable restoration change identifier, and verify the resulting listing. Do not assume the recreated entry will have its former identity.

Restoration is not instantaneous delivery recovery. Recheck the actual account-mail flow and its authentication evidence after restoring the intended DNS configuration. If the migration fails its pre-agreed delivery criteria, stop further cleanup and follow the approved restoration sequence; avoid improvising unrelated record changes during the same incident.

The portability test is concrete: can the team replace the provider adapter while preserving exact selection, approval, before-state storage, reconciliation, and delivery acceptance? If those rules are spread across provider-specific call sites, migration requires auditing every caller. Keeping them in application code makes the next vendor decision smaller, while leaving provider-specific DNS semantics explicit.

## References

- [Cloudflare DNS record documentation](https://developers.cloudflare.com/dns/manage-dns-records/)
- [Amazon Route 53 record-set changes](https://docs.aws.amazon.com/Route53/latest/APIReference/API_ChangeResourceRecordSets.html)
- [Google Cloud DNS record management](https://cloud.google.com/dns/docs/records)
- [RFC 7489: DMARC](https://datatracker.ietf.org/doc/html/rfc7489)

If the consolidated API boundary fits your workflow, start by reviewing the DNS contract in the [Infrai documentation](https://docs.infrai.cc).
