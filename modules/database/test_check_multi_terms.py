from modules.database.rules_db import RulesDB

db = RulesDB()
for r in db.get_all_rules(schema="native"):
    if r.rule_type != "correlation":
        continue
    agg = r.query_body["aggs"]["correlation_buckets"]
    if "multi_terms" in agg:
        print(r.title)
        print("  group_fields:", r.group_fields)
        print("  size:", agg["multi_terms"].get("size"))