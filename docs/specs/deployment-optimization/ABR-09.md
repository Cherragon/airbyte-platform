# ABR-09 · Comparison ledger and release decision

**Hold release.** Evidence here is for source and offline configuration only.
The private dependency, execution, recovery, resource and economic gates are
open. The Cloud run did not provision infrastructure or change an installation.
No cost, savings, security or SLO outcome is inferred.

## Comparable cost input

Use five stages with the same workload, duration, offered logical syncs, code
build, region and connector/fixture pins: incumbent baseline, external stores,
warm right-size, job profiles and elastic compute. Record environment evidence
and price/invoice sources, sampling time and capacity window, per-container
reservations and actual p50/p95/p99/peak, per-attempt and per-success cores/GiB
seconds, records/bytes/objects, failed retries and billable node allocation.
Provide migration one-time cost separately from recurring cost.

Run `python3 tools/cherragon/airbyte/shared/economics.py measured-evidence.json`
after filling all fields from measurements. The JSON contract:

- Top-level `currency`, `region`, `price_receipt`, `fixture`,
  `allocation_policy`, `build` identify the common comparison envelope.
- `stages` has exactly `baseline`, `external`, `warm`, `jobs`, `elastic`.
  Each has observed `hours`, `offered_jobs`, `successful_jobs`, `attempts`,
  `billable_node_hours`, `site_billable` and `cost`. Keep the actual
  site bill in its own field, independent of shared allocation calculations.
- `cost` has `incremental_compute`, `marginal_database`,
  `marginal_storage`, `network`, `telemetry`,
  `retained_legacy_storage`, `allocated_shared_fixed`, all in the stated
  currency for the window. Assign mutually exclusive costs. Enter a zero only
  when verified. Fixed allocations report attribution of shared cost and are
  separate from marginal cost, not added to `site_billable` a second time.

730-hour normalization is an illustrative comparison, not an invoice. Report
marginal cost per successful logical sync and reserve/usage gains separately.
Compare measured HA, cold and warm options against the agreed resource and
spend ceiling. On rented fixed hardware account for freed capacity until a
verified reduction in rented/avoided hardware and actual billing.

## Implementation and qualification ledger

| Package | Evidence submitted | Blocking proof and owner |
|---|---|---|
| 00 | Source inventory, live preflight and baseline procedure | Operator must supply installed digests, exact release approvals, private IaC and an agreed baseline and SLO/RPO/RTO envelope. |
| 01 | Scoped logical DB provisioning, external JDBC and separate Temporal config | DB operator: actual PG major compatibility, scoped policies/roles, migration and visibility/history roundtrip, pool budget and qualified PgBouncer route where present. |
| 02 | Private LocalStack provisioning and native S3 endpoint/addressing/credential bindings | The storage tests now compile and pass, including session credentials. Validate exact private/AWS storage credentials, endpoint, deny policies and all native object operations. |
| 03 | Strict lint and both fixture renders, expected workloads/hooks and scoped access manifest | Operator: isolated fresh/repeated install, private routes, API/bearer auth, hook lifecycle, actual job identity, Account and Context integration. |
| 04 | Scoped metric procedure and sanitized per-container inventory | Existing telemetry and fixture: measured requests, usage, GC, SLO and iterative role sizing. |
| 05 | Source/manifest-backed retain decisions | Live recurring recovery, manifest and Temporal setup checks. Retain established components. |
| 06 | Native resource binding and fallback tests | Actual admitted Pod resource profiles, privilege precedence, global admission, tenant and quick-job qualification. |
| 07 | Opt-in shared quota render and qualification matrix | Existing capacity provisioner, 24h schedule and failure/load traces, safe limits and confirmed scaling. |
| 08 | Fencing, recovery and security rehearsal procedures | Approved fixture, verified writer fence, restore and measured RPO/RTO, negative checks, exact run correlation. |
| 09 | Cost calculator and comparable evidence schema, tested with synthetic inputs | Measured stages plus price/billing inputs and independent decision. |

No acceptance gate is marked accepted. G1 needs native DB/S3 and deployed
inventory qualification. G2 needs live platform resources and access. G3 needs
actual execution and elasticity. G4 needs security and recovery rehearsals.
G5 needs measured economics and owner decision. Independent reviewers should
review the exact stacked heads and publish an outcome before acceptance.
Owner approval for a deployment, spending, production exposure or retirement
is distinct from review or merge of source. Confirm license and entitlement
gates using the approved release process.
