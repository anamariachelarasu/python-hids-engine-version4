from typing import Any, Dict, List, Optional, Tuple
from datetime import datetime

from modules.database.rules_db import RuleRecord
from modules.parser.correlation_plan import condition_is_met
from modules.parser.alerts import Alert
from modules.parser.translator import is_keyword_field
from modules.parser.temporal import to_iso, evaluation_window, events_filters, time_aggregations, COMPOSITE_PAGE_SIZE, terms_sources, time_value, MAX_COMPOSITE_PAGES, display_values

#opensearch maximum is 40000. memory per group is about 8 bytes * precision_threshold
PRECISION_THRESHOLD = 3000

def value_count_query(plan: Dict[str, Any], eval_window: Tuple[str, datetime, datetime], after_key: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    time_field, start, end = eval_window
    count_field = plan["count_field"]

    bool_query: Dict[str, Any] = {
        "filter": events_filters(plan["query"], time_field, start, end)
    }

    #an empty string is a value for a keyword field, but never a real host / user: it must not be counted
    #a term query with "" on a numeric field would be an error, so only keyword fields get this exclusion
    #(".keyword" in plans imported before the lowercase subfield, ".lower" in the new ones)
    if is_keyword_field(count_field):
        bool_query["must_not"] = [{"term": {count_field: ""}}]

    fields = plan["fields"]
    #with group-by fields, time_aggregations also asks for the first event of each group (its spelling, for the alert)
    sub_aggregations = time_aggregations(time_field, fields)
    sub_aggregations["distinct"] = {"cardinality": {"field": count_field, "precision_threshold": PRECISION_THRESHOLD}}

    body: Dict[str, Any] = {"size": 0, "query": {"bool": bool_query}}

    if len(fields) == 0:
        #no group-by: all the events are one single group
        body["track_total_hits"] = True
        body["aggs"] = sub_aggregations
        return body

    composite: Dict[str, Any] = {"size": COMPOSITE_PAGE_SIZE, "sources": terms_sources(fields)}
    if after_key is not None:
        composite["after"] = after_key
    body["aggs"] = {"groups": {"composite": composite, "aggs": sub_aggregations}}
    return body

#every group with events in the window, with its distinct count (the threshold is NOT applied here)
def value_count_groups(os_connector: Any, events_index: str, plan: Dict[str, Any], eval_window: Tuple[str, datetime, datetime]) -> List[Dict[str, Any]]:
    groups: List[Dict[str, Any]] = []
    fields = plan["fields"]

    if len(fields) == 0:
        response = os_connector.search(events_index, value_count_query(plan, eval_window))
        total = response.get("hits", {}).get("total", {}).get("value", 0)
        if total > 0:
            groups.append(make_group([], total, response.get("aggregations", {})))
        return groups

    after_key = None
    for page_number in range(MAX_COMPOSITE_PAGES):
        response = os_connector.search(events_index, value_count_query(plan, eval_window, after_key))
        result = response.get("aggregations", {}).get("groups", {})
        buckets = result.get("buckets", [])

        #a bucket looks like {"key": {"f0": "admin", "f1": "DC01"}, "doc_count": 7,
        #                     "distinct": {"value": 4}, "first_seen": {...}, "last_seen": {...}}
        for bucket in buckets:
            values = []
            for position in range(len(fields)):
                values.append(bucket["key"]["f" + str(position)])
            #lower-case key -> the first event's spelling
            values = display_values(bucket, fields, values)
            groups.append(make_group(values, bucket.get("doc_count", 0), bucket))

        after_key = result.get("after_key")
        if len(buckets) == 0 or after_key is None:
            return groups

    raise RuntimeError(f"value_count {plan.get('rule_id')}: more than {COMPOSITE_PAGE_SIZE * MAX_COMPOSITE_PAGES} "
                       f"groups in the window, the group-by is too wide")

#one group of an answer 
def make_group(values: List[Any], doc_count: int, aggregations: Dict[str, Any]) -> Dict[str, Any]:
    distinct_result = aggregations.get("distinct") or {}
    return {
        "values": values,
        "doc_count": int(doc_count),
        "distinct": int(distinct_result.get("value") or 0),
        "first_seen": time_value(aggregations.get("first_seen")),
        "last_seen": time_value(aggregations.get("last_seen")),
    }

#the groups whose distinct count meets the condition (a group with 0 distinct values never fires)
def value_count_matches(plan: Dict[str, Any], groups: List[Dict[str, Any]])-> List[Dict[str,Any]]:
    op = plan["condition"]["op"]
    count = plan["condition"]["count"]
    matches = []
    for group in groups:
        if group["distinct"] > 0 and condition_is_met(op, group["distinct"], count):
            matches.append(group)
    return matches

def value_count_alert(rule: RuleRecord, plan: Dict[str, Any], group: Dict[str, Any], eval_window: Tuple[str, datetime, datetime])-> Alert:
    _, start, end = eval_window

    #group-by name -> value (the names are the ones of the yaml)
    group_key = {}
    for position in range(len(plan["group_by"])):
        group_key[plan["group_by"][position]] = group["values"][position]

    host = None
    for host_field in ["Hostname", "ComputerName", "host.name", "host"]:
        if group_key.get(host_field):
            host = str(group_key[host_field])
            break

    summary_data: Dict[str, Any] = {
        "correlation_type": "value_count",
        #the name written in the yaml when the plan has it, otherwise the mapped aggregation field
        "count_field": plan.get("source_count_field") or plan["count_field"],
        "distinct_count": group["distinct"],
        "condition": plan["condition"]["op"] + " " + str(plan["condition"]["count"]),
    }
    if group["first_seen"] is not None:
        summary_data["first_seen"] = to_iso(group["first_seen"])
    if group["last_seen"] is not None:
        summary_data["last_seen"] = to_iso(group["last_seen"])

    return Alert(
        rule_title=rule.title,
        alert_type="correlation",
        rule_id=rule.rule_id,
        rule_level=rule.level,
        source_path=rule.source_path,
        #events that were seen; the distinct count is in summary data
        event_count=group["doc_count"],
        group_key=group_key,
        hostname=host,
        timestamp=to_iso(end),
        time_window_start=to_iso(start),
        time_window_end=to_iso(end),
        rule_tags=rule.rule_tags,
        summary_data=summary_data,
    )

#evaluates one value_count rule on scheduler window and returns its alerts (one per group that fired)
def evaluate_value_count(os_connector: Any, events_index: str, rule: RuleRecord, window: Tuple[str, datetime, datetime])->List[Alert]:
    plan = rule.correlation_plan
    if plan.get("type") != "value_count":
        raise ValueError(f"{rule.title}: not a value_count plan")
    if plan.get("skip_reason"):
        raise ValueError(f"{rule.title}: rule skipped at import: {plan['skip_reason']}")

    _, start, end = window
    if int((end-start).total_seconds()) <= 0:
        raise ValueError(f"{rule.title}: empty scheduler window")

    eval_window = evaluation_window(plan, window)
    groups = value_count_groups(os_connector, events_index, plan, eval_window)
    matches = value_count_matches(plan, groups)

    alerts = []
    #sorted: the same answer always gives the alerts in the same order
    for group in sorted(matches, key=lambda g: [str(v) for v in g["values"]]):
        alerts.append(value_count_alert(rule, plan, group, eval_window))
    return alerts