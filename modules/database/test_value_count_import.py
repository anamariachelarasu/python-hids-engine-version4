"""Offline unit tests for value_count correlation planning and import."""

import shutil
import unittest
from pathlib import Path
from uuid import uuid4

from sigma.correlations import SigmaCorrelationRule, SigmaExtendedCorrelationCondition
from sigma.rule import SigmaRule

from modules.database.import_rules import import_rules, import_value_count_rule
from modules.database.rules_db import RulesDB
from modules.parser.correlation_plan import build_value_count_plan


ATOMIC_YAML = """\
title: Atomic test rule
name: atomic_test
logsource:
  product: windows
  service: security
detection:
  selection:
    EventID: 4723
  condition: selection
"""


def correlation_yaml(title="Value count test", condition=None, group_by="Hostname"):
    if condition is None:
        condition = "    gte: 10\n    field: Hostname\n"
    return (
        f"title: {title}\n"
        "name: value_count_test\n"
        "correlation:\n"
        "  type: value_count\n"
        "  rules:\n"
        "    - atomic_test\n"
        f"  group-by: [{group_by}]\n"
        "  timespan: 10m\n"
        "  condition:\n"
        f"{condition}"
    )


class ValueCountImportTests(unittest.TestCase):
    def setUp(self):
        self.atomic_rule = SigmaRule.from_yaml(ATOMIC_YAML)
        self.atomic_by_name = {
            "atomic_test": {
                "kind": "atomic",
                "rule_id": "atomic_test",
                "query": "EventID:4723",
                "logsource": self.atomic_rule.logsource,
            }
        }

    def make_correlation(self, title="Value count test", condition=None):
        return SigmaCorrelationRule.from_yaml(correlation_yaml(title=title, condition=condition))

    def import_one(self, rule, correlation_names=None):
        return import_value_count_rule(rule, "native", self.atomic_by_name, correlation_names or {},)

    def test_builds_plan_for_valid_rule(self):
        rule = self.make_correlation()
        plan = build_value_count_plan(rule, query="EventID:4723", schema="native", logsource=self.atomic_rule.logsource, lookback=600,)

        self.assertEqual(plan["type"], "value_count")
        self.assertEqual(plan["group_by"], ["Hostname"])
        self.assertEqual(plan["fields"], ["Hostname.keyword"])
        self.assertEqual(plan["count_field"], "Hostname.keyword")
        self.assertEqual(plan["query"], "EventID:4723")
        self.assertEqual(plan["lookback"], 600)
        self.assertEqual(plan["condition"], {"op": "gte", "count": 10})
        self.assertIn("v", plan)
        self.assertIn("rule_id", plan)

    def test_plan_maps_fields_native_and_ecs(self):
        rule = self.make_correlation()
        native = build_value_count_plan(rule, "EventID:4723", "native", self.atomic_rule.logsource, 600)
        ecs = build_value_count_plan(rule, "EventID:4723", "ecs", self.atomic_rule.logsource, 600)

        # The ECS pipeline maps Hostname to host.name; aggregation_field adds .keyword for terms aggregation.
        self.assertEqual(native["fields"], ["Hostname.keyword"])
        self.assertEqual(native["count_field"], "Hostname.keyword")
        self.assertEqual(ecs["fields"], ["host.name.keyword"])
        self.assertEqual(ecs["count_field"], "host.name.keyword")

    def test_skip_reasons_for_invalid_operator_and_missing_field(self):
        unsupported_operator = self.make_correlation(
            "Unsupported operator", "    lt: 10\n    field: Hostname\n"
        )
        # pySigma rejects value_count YAML without condition.field, so model the parsed object
        # after field removal to verify our importer's skip_reason behavior.
        missing_field = self.make_correlation("Missing field")
        missing_field.condition.fieldref = None

        operator_record = self.import_one(unsupported_operator)
        field_record = self.import_one(missing_field)

        self.assertIn("operator 'lt' is not supported", operator_record.correlation_plan["skip_reason"])
        self.assertIn("condition.field is required", field_record.correlation_plan["skip_reason"])

    def test_skip_reason_for_unresolved_reference(self):
        rule = SigmaCorrelationRule.from_yaml(correlation_yaml().replace("atomic_test", "missing_atomic"))

        record = self.import_one(rule)
        self.assertEqual(record.correlation_plan["skip_reason"], "unresolved reference(s): missing_atomic")

    def test_skip_reason_for_correlation_reference(self):
        rule = SigmaCorrelationRule.from_yaml(correlation_yaml().replace("atomic_test", "child_correlation"))
        
        record = self.import_one(rule, {"child_correlation": 0})
        self.assertIn("only atomic references are supported", record.correlation_plan["skip_reason"])

    def test_skip_reason_for_extended_condition(self):
        rule = self.make_correlation("Extended condition")
        rule.condition = SigmaExtendedCorrelationCondition("value_count_test and atomic_test")
        record = self.import_one(rule)
        self.assertIn("extended correlation conditions", record.correlation_plan["skip_reason"])

    def test_import_persists_plan_and_skip_reason(self):
        temp_root = Path("data") / f"_value_count_test_{uuid4().hex}"
        temp_root.mkdir()
        try:
            root = temp_root / "rules"
            correlations = root / "correlation"
            correlations.mkdir(parents=True)
            (root / "atomic.yml").write_text(ATOMIC_YAML, encoding="utf-8")
            (correlations / "valid.yml").write_text(correlation_yaml("Valid value count"), encoding="utf-8")
            db_path = temp_root / "rules.db"

            import_rules(str(root), schema="native", db_path=db_path)
            invalid_rule = self.make_correlation("Invalid value count")
            invalid_rule.condition.fieldref = None
            invalid_record = self.import_one(invalid_rule)
            RulesDB(db_path).upsert_rules([invalid_record])
            records = RulesDB(db_path).get_all_rules(schema="native")
            by_title = {record.title: record for record in records}

            self.assertEqual(by_title["Valid value count"].correlation_plan["type"], "value_count")
            self.assertEqual(by_title["Valid value count"].correlation_plan["count_field"], "Hostname.keyword")
            self.assertIn("skip_reason", by_title["Invalid value count"].correlation_plan)
            self.assertIn("condition.field is required", by_title["Invalid value count"].correlation_plan["skip_reason"])
        finally:
            shutil.rmtree(temp_root)

if __name__ == "__main__":
    unittest.main()
