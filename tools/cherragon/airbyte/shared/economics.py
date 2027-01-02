"""Calculate comparable cost views from operator-supplied observations."""
import json
from decimal import Decimal
from pathlib import Path
import sys


STAGES = ("baseline", "external", "warm", "jobs", "elastic")
COST_FIELDS = (
    "incremental_compute", "marginal_database", "marginal_storage", "network",
    "telemetry", "retained_legacy_storage", "allocated_shared_fixed",
)


def nonnegative(value, name):
    if type(value) not in (int, Decimal) or not Decimal(value).is_finite() or value < 0:
        raise ValueError(f"{name} must be a finite nonnegative JSON number")
    return Decimal(value)


def evaluate(evidence):
    for field in ("currency", "region", "price_receipt", "fixture", "allocation_policy", "build"):
        if not isinstance(evidence[field], str) or not evidence[field].strip():
            raise ValueError(f"{field} is required")

    if set(evidence["stages"]) != set(STAGES):
        raise ValueError("Supply observations for all five comparison stages")
    baseline = evidence["stages"]["baseline"]
    hours = nonnegative(baseline["hours"], "hours")
    offered = baseline["offered_jobs"]
    if hours == 0 or type(offered) is not int or offered <= 0:
        raise ValueError("A positive common duration and offered job count are required")

    rows = {}
    for stage in STAGES:
        source = evidence["stages"][stage]
        if nonnegative(source["hours"], "hours") != hours or type(source["offered_jobs"]) is not int or source["offered_jobs"] != offered:
            raise ValueError("Comparison requires equal duration and offered logical work")
        succeeded = source["successful_jobs"]
        attempts = source["attempts"]
        if type(succeeded) is not int or not 0 <= succeeded <= offered:
            raise ValueError(f"{stage} has an invalid successful job count")
        if type(attempts) is not int or attempts < succeeded:
            raise ValueError(f"{stage} has an invalid attempt count")
        if set(source["cost"]) != set(COST_FIELDS):
            raise ValueError(f"{stage} must explicitly account for each cost category")
        costs = {key: nonnegative(source["cost"][key], key) for key in COST_FIELDS}
        marginal = sum(costs[key] for key in COST_FIELDS if key != "allocated_shared_fixed")
        total = marginal + costs["allocated_shared_fixed"]
        rows[stage] = {
            "node_hours": nonnegative(source["billable_node_hours"], "billable_node_hours"),
            "attempts": attempts,
            "successful_jobs": succeeded,
            "observed_marginal": marginal,
            "observed_with_shared_allocation": total,
            "observed_site_billable": nonnegative(source["site_billable"], "site_billable"),
            "normalized_monthly_marginal": marginal * 730 / hours,
            "normalized_monthly_with_shared_allocation": total * 730 / hours,
            "marginal_per_success": marginal / succeeded if succeeded else None,
        }
    return rows


def main():
    if len(sys.argv) != 2:
        raise SystemExit("Usage: economics.py <measured-evidence.json>")
    try:
        evidence = json.loads(Path(sys.argv[1]).read_text(), parse_float=Decimal)
        print(json.dumps(evaluate(evidence), indent=2, default=str))
    except (OSError, KeyError, TypeError, ValueError) as error:
        raise SystemExit(f"Incomplete or incomparable evidence: {error}") from error


if __name__ == "__main__":
    main()
