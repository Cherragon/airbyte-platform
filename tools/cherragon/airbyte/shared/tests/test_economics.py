from copy import deepcopy
from decimal import Decimal
import sys
from pathlib import Path
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from economics import COST_FIELDS, STAGES, evaluate


class CostComparison(unittest.TestCase):
    def setUp(self):
        # Synthetic accounting inputs exercise arithmetic only.
        stage = {
            "hours": 10, "offered_jobs": 20, "successful_jobs": 10, "attempts": 13,
            "billable_node_hours": 12,
            "site_billable": 30,
            "cost": dict.fromkeys(COST_FIELDS, 1),
        }
        self.evidence = {
            "currency": "USD", "region": "fixture", "price_receipt": "fixture",
            "fixture": "fixture", "allocation_policy": "fixture", "build": "fixture",
            "stages": {name: deepcopy(stage) for name in STAGES},
        }

    def test_keeps_marginal_allocated_and_site_cost_distinct(self):
        row = evaluate(self.evidence)["baseline"]
        self.assertEqual(30, row["observed_site_billable"])
        self.assertEqual(6, row["observed_marginal"])
        self.assertEqual(7, row["observed_with_shared_allocation"])
        self.assertEqual(438, row["normalized_monthly_marginal"])
        self.assertEqual(Decimal("0.6"), row["marginal_per_success"])

    def test_no_cost_per_success_when_no_job_succeeded(self):
        self.evidence["stages"]["elastic"]["successful_jobs"] = 0
        self.assertIsNone(evaluate(self.evidence)["elastic"]["marginal_per_success"])

    def test_rejects_incomplete_or_unequal_comparison(self):
        self.evidence["stages"]["warm"]["hours"] = 5
        with self.assertRaises(ValueError):
            evaluate(self.evidence)
        self.evidence["stages"]["warm"]["hours"] = 10
        del self.evidence["stages"]["warm"]["cost"]["retained_legacy_storage"]
        with self.assertRaises(ValueError):
            evaluate(self.evidence)
