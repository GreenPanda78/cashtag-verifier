# BNT-101 · Evidence for Cashtag rechecks

[Bounty requirements](https://zagnu-bounty-website.vercel.app/bounties/101) · [Zagnu architecture overview](https://github.com/zagnu-labs/zagnu-casa-tier2/blob/main/1.1-architecture.md)

**Decision rule** — A public handle can still resolve after ownership changes. Conversely, a missing result can reflect limited access. Keep the last verified binding intact until there is reliable evidence about the same customer. Never redirect payments to a newly observed handle automatically.

## What Cash App documents

| Source | Evidence available | Limits on the decision |
| --- | --- | --- |
| [Retrieve customer](https://developers.cash.app/cash-app-pay-partner-api/api-reference/network-api/retrieve-customer) | A signed `GET /network/v1/customers/{customer_id}` with `CUSTOMERS_READ` returns a customer ID and Cashtag. Compare the ID with the original trusted account link before comparing the handle. | A 404 concerns the requested customer resource. It does not establish global handle availability or deletion. |
| [List customers](https://developers.cash.app/cash-app-pay-partner-api/api-reference/network-api/list-customers) | A signed `GET /network/v1/customers?cashtag=...` filters customers who have authorized that client. The documented ceiling is 50 requests per second. | Empty results cannot distinguish an unknown customer from a nonexistent handle. A match alone cannot prove who owns the stored payment destination. |
| [Customer updates](https://developers.cash.app/cash-app-pay-partner-api/api-reference/network-api/customer-updated) and [signature verification](https://developers.cash.app/cash-app-pay-partner-api/guides/technical-guides/webhooks/webhook-signature-generation) | An authenticated update can trigger an early recheck. Deduplicate by event ID. | A reference ID edit can also trigger this event. Retries can arrive up to 72 hours later. Read the current state before deciding. |
| [Cash App terms](https://cash.app/us/en/legal/tos) and [acceptable use](https://cash.app/us/en/legal/acceptable-use-policy) | Cashtags can change or become unavailable. | No documented anonymous global lookup was identified. Public profile HTML, redirects, bot challenges, and generic 404s cannot establish ownership. Confirm permission for any existing public endpoint before automating access. |

These are documentation findings. No live customer, payment or order book requests were made. Zagnu’s public architecture describes Go services, PostgreSQL and Kafka. It does not establish which component owns the Cashtag binding, what endpoint access it has, or how it updates the order book. Partner API access and linked customer IDs remain unverified.

## Implementation choices

The worker uses only Retrieve customer. It builds the canonical GET path, signs the present Accept, Authorization and Host headers plus the empty-body digest, and sends the V1 HMAC with the configured [region](https://developers.cash.app/cash-app-pay-partner-api/guides/technical-guides/api-fundamentals/requests/regions-and-localization). See [Signing requests](https://developers.cash.app/cash-app-pay-partner-api/guides/technical-guides/api-fundamentals/requests/signing-requests). The signing fixture tests a locally calculated vector. It still needs confirmation with an authorized partner sandbox.

The [error reference](https://developers.cash.app/cash-app-pay-partner-api/guides/technical-guides/api-fundamentals/errors/error-code-reference) advises against retrying NOT_FOUND for the same ID. Only a structured [error response](https://developers.cash.app/cash-app-pay-partner-api/guides/technical-guides/api-fundamentals/errors/error-handling) with this code and HTTP 404 marks the linked resource unavailable. A new binding version is required to resume. Authentication failures and unexpected bodies trigger a shared pause. List customers and webhook ingestion are outside the worker.

## Cases for the backend integration suite

| Observation | Expected behavior |
| --- | --- |
| Same trusted ID and same normalized handle | Record successful verification and clear prior suspicion for this binding version. |
| Same trusted ID and different handle | Flag possible change, schedule independent confirmation, and alert for re-linking. Preserve the stored destination. |
| Wrong ID, absent binding, malformed response, empty search or unrelated redirect | Record an inconclusive result. Never count it as confirmation of invalidity. |
| Timeout, 429 or server failure | Apply bounded backoff with jitter and shared rate limits. Honor Retry-After. Keep transient failures separate from identity evidence. |
| Authentication failure, challenge or sudden spike in missing results | Stop affected requests, alert operators and suppress automated removals. |
| Handle edited during a check, lease expiry, competing workers or delayed webhook | Reject stale writes by version and lease token. Revalidate the binding before any downstream action. |
| No recent successful checks or a growing overdue queue | Alert on freshness and oldest overdue work even when the worker emits no errors. |

## Audit boundary

The existing worker source is required to trace enrollment, scheduling, endpoint permissions, stored identifiers, matching, failure counters, logging and the final order book action. The standalone tests exercise local fixtures. The backend cases above have not been run against Zagnu.
