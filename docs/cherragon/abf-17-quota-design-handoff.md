# ABF-17 — Shared cross-source quota management: technical design workstream

Status: authorized design/research, not yet ABF-18/19 implementation. The published baseline remains in use. This work can proceed in parallel with CQ and local deployment acceptance.

## Non-negotiable boundaries

- Begin from the merged release baselines: Platform `754d83379d09fe4e5b95ae1029929f772b2ef24d`, CDK `e24cfb2a21efc1c39109bcfa72cb8513660d5704` (published runtime 7.53.100). Keep this work separate from the installed release and existing deployment PRs.
- Reuse the delegated Contexts admission and Account credential-resolution contract. Do not add independent Airbyte workspace grants, credential selection, provisioning, or duplicate authorization. Contexts search/retrieval is a separate track; no Contexts or Account code change is in scope.
- Retain upstream source images; run eligible renewable declarative sources on the existing shared CDK runtime. No mass source forks, connector rebuilds, broadening auth restrictions, or automatic activation of candidate credentials.
- Static inspection, fixture qualification, real-provider qualification and owner approval are different evidence states. Missing or ambiguous evidence must be explicit; preserve ordinary unmanaged execution. No customer credentials or secrets in artifacts, tests, or logs.
- Work on implementation and focused tests only. No full platform/container builds, publishing, deployment or customer-provider access. Live qualification on a candidate release is a later separate gate. Submit a PR with code/test evidence and remaining gaps; do not merge or publish independently.

## Goal

Prevent over-admission and inefficient retries when concurrent Airbyte jobs share provider quotas. Model real provider quota dimensions across sources, not a Gmail-specific limit override, and reuse current scheduler and CDK rate-management seams.

## Required technical deep dive

1. Trace current Platform scheduler/Temporal retry, worker/launcher, workload/attempt identity and managed receipt/cancellation path; verify actual ABF-05–08-equivalent cancellation, checkpoint and delivery guarantees relevant to quota waits/retries. Separate existing behavior, demonstrated gaps and changes needed; no unnecessary redesign of scheduler.
2. Trace pinned CDK `HTTPAPIBudget`, `HttpRequester`, `HttpClient`, error/backoff and managed auth paths; understand existing per-process sharing and concurrent streams; inventory auth, SDK, native, Java, file and direct transport paths outside enforcement. Identify exact source files, symbols and tests at both baselines.
3. Research provider rate policies against official source contracts (Gmail-like weighted requests and at least one independent provider/scope model). Model project/app, user/account, installation, API/method, operation costs, windows, concurrent limits and provider feedback. Distinguish documented rules, installation-configurable entitlements and unknown/shared external activity; never extract refresh tokens or infer credentials from secret values. Rate limits must be configurable rather than hard-coded to a single tier.
4. Design a provider-neutral versioned policy and stable identity binding from authorized non-secret credential/workload metadata; token renewal must not create new quota identities. Propose atomic multi-budget reservation and reconciliation, separate concurrency leases, Retry-After/cooldown, fairness, bounded waiting, cancellation, expiry, failure and restart behavior; account for unknown requests and feedback. Evaluate reuse of existing durable platform storage and latency/HA; no standalone service unless justified and approved.
5. Specify minimal ABF-18 Platform implementation and ABF-19 Python CDK hooks using identified code seams; show exact flow and error/timeout/retry semantics, version/capability negotiation, stock/unsupported paths and staged rollout. Do not claim adapter coverage where request paths bypass hooks.

## Deliverables and acceptance

- One reviewed technical specification, actual source inventory and dependency/coverage matrix, exact proposed API/policy schema, coordination/persistence approach with alternatives/tradeoffs, and implementation tasks split across both repos.
- Acceptance cases: ten distinct account jobs sharing one project, same account concurrent jobs, independent projects, weighted multi-budget calls, bursts/windows, fairness, token renewals, 429/Retry-After, provider error classification, lease expiry/cancel, coordinator outage/restart and stale late writes. Include proof that waiting/retry never drops records or advances unsafe checkpoints, plus representative unsupported-path negative control.
- Use deterministic simulated provider policies for future code tests; no live quota consumption, purchases, production changes or hard-coded Gmail-only logic. No ABF-18/19 code or deployment until ABF-17 contract approved. Submit a reviewable design PR with unresolved decisions clearly identified.
