# Backend integration contract

## What the service owns

The verifier owns its PostgreSQL tables and publishes advisory snapshots to Kafka. The upstream service owns consent, ownership proofs, customer linking and the canonical binding version. The order book owner retains all authority over eligibility. Neither payments nor blockchain operations are dependencies of this service.

### Enroll, replace and unlink

Have a trusted adapter inside the verifier boundary consume authenticated account-link events from the owning backend. Bind parameters to the SQL function below. Acknowledge the upstream message only after the database commit. Use a stable opaque UUID for each payment destination and a strictly increasing positive 64-bit version. Replaying a version is a no-op. Never reuse a version for different data.

```sql
SELECT set_binding($1::uuid, $2::bigint, $3::text, $4::text);
```

| Change | Handle | Customer ID |
| --- | --- | --- |
| Link or edit | Current enrolled Cashtag | Cash App customer ID established by the trusted linking flow |
| Import handle only | Stored Cashtag | SQL NULL |
| Revoke consent or unlink | SQL NULL | SQL NULL |

Do not accept a customer ID asserted by a user or bind the first result of a search. Use an ID the client is permitted to read. A higher version resets evidence and invalidates in-flight work. An unlink retains a version tombstone without a handle or customer ID. Already admitted requests may finish, but their results are fenced out. An upstream unlink must also invalidate earlier notifications at the consumer.

For an offline integration check after migrating a **disposable test database**, these calls exercise a missing link and an unlink without a provider request.

```sql
SELECT set_binding('64a9f202-f43f-4bcf-b023-70b86b0afcce', 1, '$example1', NULL);
-- Wait for needs_link before testing the tombstone.
SELECT version, state, reason, due_at FROM bindings
WHERE binding_id = '64a9f202-f43f-4bcf-b023-70b86b0afcce';
SELECT set_binding('64a9f202-f43f-4bcf-b023-70b86b0afcce', 2, NULL, NULL);
```

Use separate migration, enrollment and worker roles. The SQL function runs with invoker rights. Only the trusted adapter should have enrollment privileges, including SELECT, INSERT and UPDATE on bindings. The worker needs SELECT and UPDATE on bindings and provider_gate, and SELECT, INSERT, UPDATE and DELETE on outbox. Limit worker updates to scheduling, verification, lease and gate columns. Use a private schema, fixed search path and encrypted storage. Keep a separate database for each environment and client. The first worker pins its host and client ID in provider_gate. Rotation of the signing key within that client does not require a new binding.

The worker also requires SELECT on `verifier_schema`. The migration role creates all objects. Preserve the ledger when backing up or restoring the database.

### Consume state changes

The topic is `cashtag.verification.v1`. The record key is the binding UUID. The value is UTF-8 JSON. Numeric identifiers are decimal strings to preserve precision.

```json
{
  "event_id": "84",
  "binding_id": "64a9f202-f43f-4bcf-b023-70b86b0afcce",
  "version": "7",
  "revision": "2",
  "state": "suspect",
  "reason": "mismatch",
  "created_at": "2026-01-01T00:00:00Z"
}
```

This is a latest-state feed. State changes and outbox inserts commit together. The publisher discards superseded rows, leases the remaining records and deletes them after acknowledgement. A crash after Kafka accepts a message can cause duplicate delivery. A broker outage triggers bounded producer attempts and durable retries with jitter capped at 256 seconds. Recovery does not require replaying provider requests.

1. Reject unknown schemas, states or keys. Validate the message source with broker ACLs.
2. Match the binding and version against the source of truth. Ignore unlinked or replaced versions. Atomically apply only a newer numeric revision for that version and deduplicate by binding, version and revision.
3. For high-impact decisions, re-read current state and verification freshness before acting. A message can become stale between publication and receipt. The feed does not emit heartbeats.
4. Use an approved re-linking or manual review flow for discrepancies. Never issue an on-chain removal, change a destination or authorize a payment from a verifier message alone.

| State | Interpretation |
| --- | --- |
| `verified` | Same linked customer ID and normalized Cashtag. Confirms the observation at that time only. |
| `suspect` | First mismatch. Check again in 15–16 minutes. A mismatch less than 15 minutes or more than two hours after the previous one restarts confirmation. |
| `changed` | Two spaced observations disagree with the enrolled handle. The replacement handle is neither stored nor emitted. A later match clears the signal. |
| `unavailable` | HTTP 404 with a single Cash App NOT_FOUND error for the linked customer resource. Investigate the client and link. Re-enroll a corrected binding before trying again. |
| `invalid_format` | Fails the local policy of an optional leading dollar sign and 1–20 ASCII alphanumerics including a letter. Review the input before re-enrolling. |
| `needs_link` | A trusted customer ID is missing. Request a permitted link. |

`pending` and `inactive` are internal lifecycle states. A transient failure records the latest reason and attempt count while preserving the prior state. Inspect `verified_at` separately from `checked_at`. A service outage never extends the freshness of previously verified evidence.

## Rollout checklist

- [ ] Trace enrollment, consent revocation, current public endpoint permissions, scheduling, existing retries and every removal path in Zagnu's backend. Map the actual identifiers to the version contract.
- [ ] Establish whether the existing users can be linked to Cash App Pay customer IDs under Zagnu's agreement. If unavailable, keep legacy rows in review and obtain a permitted validation source. Never scrape or bypass restrictions.
- [ ] Confirm signing and error fixtures with authorized sandbox credentials. Compare local handle rules with Zagnu's enrollment rules.
- [ ] Test the upstream adapter and idempotent consumer with synthetic fixtures. Validate broker ACLs, retries, lag alerts and outage recovery.
- [ ] Shadow a limited cohort, compare signals against independently reviewed outcomes, and verify that no worker can change order book eligibility. Inspect the old removal path before transitioning any traffic.
- [ ] Establish a freshness objective, scale for actual volume and retire overlapping scheduling only after reconciliation.
