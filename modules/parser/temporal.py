#evaluates temporal correlation rules at run time, from the plan stored in rules.db (see correlation_plan.py)
#stage 3: the referenced rules are atomic rules. a referenced correlation (chaining) is evaluated in stage 4.
#
#theory
#------
#a temporal correlation fires for a group (e.g. user "admin" on host "DC01") when at least N DIFFERENT referenced
#rules matched events of that group inside the lookback window. it counts rules, not events: 10 successful logons of
#one user count as ONE matched rule.
#
#lookback window
#  the scheduler runs every "interval" seconds on the window [start, end). a correlation looks further back, over
#  [end - L, end), where L = max(timespan of the rule, length of the scheduler window). this is the same rule as for
#  the event_count rules (main.loopback_seconds). the lookback windows of consecutive ticks overlap, so the same group
#  can match on several ticks in a row; the cooldown of main.run_window silences the repeats (stage 5).
#
#sub-queries and join
#  opensearch cannot join the results of different queries, so the work is split in three:
#  1. one query per referenced rule: "which groups have events of this rule in [end - L, end)?"
#     the query is the lucene query of the rule + the time range; an aggregation groups the events by the fields of
#     THAT rule (translated at import, aliases included: TargetUserName for one rule, SubjectUserName for another,
#     both meaning "user")
#  2. the join, in python: the groups of all the rules are put together by their key (the values of the group-by
#     fields), and for every key the distinct rules that matched are counted
#  3. the condition of the plan (e.g. gte 2) decides which keys produce an alert
#
#composite aggregation
#  "terms" / "multi_terms" (used by event_count) return only the top N groups. for a join EVERY group is needed, so a
#  composite aggregation is used: it returns all the groups, one page at a time. every answer has an "after_key"
#  (the key of the last group of the page); the next request sends it back as "after" and gets the next page.
#  an empty page (or an answer without after_key) means there are no more groups.
#
#key normalization
#  the same user can be written "Admin" in one event and "admin" in another ("DC01" / "dc01"). windows names are not
#  case-sensitive, so the join compares the values in lowercase and without spaces around them. the alert shows the
#  values as they were written in the events (taken from the first referenced rule that has the group).
#
#errors
#  a failed sub-query (opensearch error, too many groups) raises an exception: the rule is NOT evaluated for this
#  window, because a join with a missing part could raise false alerts or miss real ones. the caller (main.run_window,
#  stage 5) records the error in "failures", like for any other rule.
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from modules.database.rules_db import RuleRecord
from modules.parser.alerts import Alert
from modules.parser.correlation_plan import condition_is_met, normalize

#groups returned in one page of a composite aggregation
COMPOSITE_PAGE_SIZE = 1000

#at most COMPOSITE_PAGE_SIZE * MAX_COMPOSITE_PAGES groups (100 000) per referenced rule and window.
#more than that means a group-by that is far too wide (e.g. a field unique per event): the rule fails instead of
#joining an incomplete list of groups
MAX_COMPOSITE_PAGES = 100


#--------------------------------------------------------------------------------------------------------------------
#time
#--------------------------------------------------------------------------------------------------------------------

#utc datetime -> iso string in ms, e.g. "2026-01-01T10:00:00.000Z"
#(the same format as main.to_iso; main.py imports this module, so this module cannot import main.py)
def to_iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


#L = max(timespan of the rule, length of the scheduler window), in seconds
#window = (time_field, start, end) of the scheduler, e.g. ("@timestamp", 10:09:00, 10:10:00)
def lookback_seconds_of(plan: Dict[str, Any], window: Tuple[str, datetime, datetime]) -> int:
    _, start, end = window
    scheduler_seconds = int((end - start).total_seconds())
    plan_seconds = int(plan.get("lookback") or 0)
    if plan_seconds > scheduler_seconds:
        return plan_seconds
    return scheduler_seconds


#the window a temporal rule looks at: [end - L, end), in the same shape as the scheduler window
def evaluation_window(plan: Dict[str, Any], window: Tuple[str, datetime, datetime]) -> Tuple[str, datetime, datetime]:
    time_field, _, end = window
    start = end - timedelta(seconds=lookback_seconds_of(plan, window))
    return (time_field, start, end)


#the result of a min / max aggregation on the time field, as a datetime (None when there is no value).
#opensearch returns a date as milliseconds since 1970-01-01 in "value", e.g. {"value": 1767261660000.0}
def time_value(aggregation_result: Optional[Dict[str, Any]]) -> Optional[datetime]:
    if not aggregation_result:
        return None
    value = aggregation_result.get("value")
    if value is None:
        return None
    return datetime.fromtimestamp(value / 1000, tz=timezone.utc)


#the earlier of two times; None means "no time" and is ignored
def earlier(first: Optional[datetime], second: Optional[datetime]) -> Optional[datetime]:
    if first is None:
        return second
    if second is None:
        return first
    if second < first:
        return second
    return first


#the later of two times; None means "no time" and is ignored
def later(first: Optional[datetime], second: Optional[datetime]) -> Optional[datetime]:
    if first is None:
        return second
    if second is None:
        return first
    if second > first:
        return second
    return first


#--------------------------------------------------------------------------------------------------------------------
#step 1 -- one referenced atomic rule: which groups have events of it in the window
#--------------------------------------------------------------------------------------------------------------------

#the opensearch request for one referenced atomic rule (one page).
#ref = the entry of the plan for that rule: {"kind": "atomic", "rule_id", "query", "fields", "source_fields"}
#after_key = None for the first page, then the "after_key" of the previous answer
def atomic_ref_query(ref: Dict[str, Any], eval_window: Tuple[str, datetime, datetime],
                     after_key: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    time_field, start, end = eval_window

    #the events of the rule, inside the evaluation window (the same query_string options as the stored rules)
    filters = [
        {"query_string": {"query": ref["query"], "analyze_wildcard": True, "default_operator": "AND"}},
        {"range": {time_field: {"gte": to_iso(start), "lt": to_iso(end)}}},
    ]

    #the first and the last event of a group (shown in the alert)
    time_aggregations = {
        "first_seen": {"min": {"field": time_field}},
        "last_seen": {"max": {"field": time_field}},
    }

    body = {"size": 0, "query": {"bool": {"filter": filters}}}

    fields = ref["fields"]
    if len(fields) == 0:
        #no group-by: all the events are one single group, so the number of events is enough
        body["track_total_hits"] = True
        body["aggs"] = time_aggregations
        return body

    #one "source" per group-by field. the names f0, f1, ... are the positions of the fields in the plan
    #(f0 = first group-by field), so the key of a group can be read back in the right order
    sources = []
    for position in range(len(fields)):
        source_name = "f" + str(position)
        sources.append({source_name: {"terms": {"field": fields[position]}}})

    composite = {"size": COMPOSITE_PAGE_SIZE, "sources": sources}
    if after_key is not None:
        composite["after"] = after_key

    body["aggs"] = {"groups": {"composite": composite, "aggs": time_aggregations}}
    return body


#the values of a group, normalized for the join: ["Admin ", "DC01"] -> ("admin", "dc01")
#(a tuple, not a list, because it is used as a dictionary key: a key must not change, and a list can change)
def normalized_key(values: List[Any]) -> Tuple[str, ...]:
    parts = []
    for value in values:
        parts.append(normalize(value))
    return tuple(parts)


#adds the events of one bucket (one group of an aggregation answer) to the groups found so far for a rule.
#two buckets can have the same normalized key ("admin" and "ADMIN"): they are merged into one group
def add_bucket(groups: Dict[Tuple[str, ...], Dict[str, Any]], values: List[Any], doc_count: int,
               first_seen: Optional[datetime], last_seen: Optional[datetime]) -> None:
    key = normalized_key(values)
    if key not in groups:
        groups[key] = {"values": values, "count": 0, "first_seen": None, "last_seen": None}
    group = groups[key]
    group["count"] = group["count"] + doc_count
    group["first_seen"] = earlier(group["first_seen"], first_seen)
    group["last_seen"] = later(group["last_seen"], last_seen)


#every group that has events of ONE referenced atomic rule in the evaluation window:
#  {normalized key: {"values": [values as written in the events], "count": events,
#                    "first_seen": datetime, "last_seen": datetime}}
#example: {("admin", "dc01"): {"values": ["admin", "DC01"], "count": 3, "first_seen": 10:01, "last_seen": 10:03}}
def atomic_ref_groups(os_connector: Any, events_index: str, ref: Dict[str, Any],
                      eval_window: Tuple[str, datetime, datetime]) -> Dict[Tuple[str, ...], Dict[str, Any]]:
    groups = {}
    fields = ref["fields"]

    if len(fields) == 0:
        #no group-by: one request, one group with the empty key ()
        response = os_connector.search(events_index, atomic_ref_query(ref, eval_window))
        total = response.get("hits", {}).get("total", {}).get("value", 0)
        if total > 0:
            aggregations = response.get("aggregations", {})
            add_bucket(groups, [], int(total),
                       time_value(aggregations.get("first_seen")), time_value(aggregations.get("last_seen")))
        return groups

    #group-by: the composite aggregation, page after page
    after_key = None
    for page_number in range(MAX_COMPOSITE_PAGES):
        response = os_connector.search(events_index, atomic_ref_query(ref, eval_window, after_key))
        result = response.get("aggregations", {}).get("groups", {})
        buckets = result.get("buckets", [])

        #a bucket looks like {"key": {"f0": "admin", "f1": "DC01"}, "doc_count": 3,
        #                     "first_seen": {"value": ...}, "last_seen": {"value": ...}}
        for bucket in buckets:
            values = []
            for position in range(len(fields)):
                values.append(bucket["key"]["f" + str(position)])
            add_bucket(groups, values, int(bucket.get("doc_count", 0)),
                       time_value(bucket.get("first_seen")), time_value(bucket.get("last_seen")))

        after_key = result.get("after_key")
        if len(buckets) == 0 or after_key is None:
            return groups

    raise RuntimeError(f"referenced rule {ref['rule_id']}: more than {COMPOSITE_PAGE_SIZE * MAX_COMPOSITE_PAGES} "
                       f"groups in the window, the group-by is too wide")


#the groups of one referenced rule, whatever its kind
def ref_groups(os_connector: Any, events_index: str, ref: Dict[str, Any],
               eval_window: Tuple[str, datetime, datetime]) -> Dict[Tuple[str, ...], Dict[str, Any]]:
    if ref["kind"] == "atomic":
        return atomic_ref_groups(os_connector, events_index, ref, eval_window)
    #stage 4 (chaining): a referenced correlation is evaluated on the ticks of the window
    raise NotImplementedError(f"chained correlation {ref['rule_id']} is not evaluated yet")


#--------------------------------------------------------------------------------------------------------------------
#steps 2 and 3 -- join and condition
#--------------------------------------------------------------------------------------------------------------------

#puts the groups of all referenced rules together, by key.
#all_ref_groups[i] = the groups of plan["refs"][i] (the result of ref_groups for that rule)
#returns {normalized key: {"values": [...], "matches": [one entry per referenced rule that has the key]}}
#example: {("admin", "dc01"): {"values": ["admin", "DC01"],
#                              "matches": [{"rule_id": "...0001", "count": 3, ...}, {"rule_id": "...0002", "count": 1, ...}]}}
def join_ref_groups(plan: Dict[str, Any], all_ref_groups: List[Dict[Tuple[str, ...], Dict[str, Any]]]) -> Dict[Tuple[str, ...], Dict[str, Any]]:
    joined = {}
    for position in range(len(all_ref_groups)):
        ref = plan["refs"][position]
        groups = all_ref_groups[position]
        for key in groups:
            group = groups[key]
            if key not in joined:
                #the values shown in the alert come from the first rule that has the group
                joined[key] = {"values": group["values"], "matches": []}
            joined[key]["matches"].append({
                "rule_id": ref["rule_id"],
                "count": group["count"],
                "first_seen": group["first_seen"],
                "last_seen": group["last_seen"],
            })
    return joined


#the groups for which the temporal rule fires in the evaluation window: the joined groups whose number of distinct
#matched rules meets the condition. a key appears at most once in the groups of a rule, so
#len(matches) = the number of DISTINCT rules that matched for that key.
#(stage 4 reuses this function to evaluate a temporal rule that is itself referenced by another correlation)
def temporal_matches(os_connector: Any, events_index: str, plan: Dict[str, Any],
                     eval_window: Tuple[str, datetime, datetime]) -> Dict[Tuple[str, ...], Dict[str, Any]]:
    #step 1: one sub-query per referenced rule
    all_ref_groups = []
    for ref in plan["refs"]:
        all_ref_groups.append(ref_groups(os_connector, events_index, ref, eval_window))

    #step 2: the join
    joined = join_ref_groups(plan, all_ref_groups)

    #step 3: the condition
    op = plan["condition"]["op"]
    count = plan["condition"]["count"]
    matches = {}
    for key in joined:
        matched_rules = len(joined[key]["matches"])
        if condition_is_met(op, matched_rules, count):
            matches[key] = joined[key]
    return matches


#--------------------------------------------------------------------------------------------------------------------
#alerts
#--------------------------------------------------------------------------------------------------------------------

#the alert of one group for which the rule fired.
#group = one value of temporal_matches: {"values": [...], "matches": [...]}
def temporal_alert(rule: RuleRecord, plan: Dict[str, Any], group: Dict[str, Any],
                   eval_window: Tuple[str, datetime, datetime]) -> Alert:
    _, start, end = eval_window

    #group-by name -> value, e.g. {"user": "admin", "Hostname": "DC01"} (the names are the ones of the yaml)
    group_key = {}
    for position in range(len(plan["group_by"])):
        group_key[plan["group_by"][position]] = group["values"][position]

    host = None
    for host_field in ["Hostname", "ComputerName", "host.name", "host"]:
        if group_key.get(host_field):
            host = str(group_key[host_field])
            break

    #what every matched rule contributed: shown to the analyst in summary_data
    event_count = 0
    first_seen = None
    last_seen = None
    matched_rules = []
    for match in group["matches"]:
        event_count = event_count + match["count"]
        first_seen = earlier(first_seen, match["first_seen"])
        last_seen = later(last_seen, match["last_seen"])
        matched_rules.append({
            "rule_id": match["rule_id"],
            "event_count": match["count"],
            "first_seen": to_iso(match["first_seen"]) if match["first_seen"] else None,
            "last_seen": to_iso(match["last_seen"]) if match["last_seen"] else None,
        })

    summary_data = {
        "correlation_type": "temporal",
        "condition": plan["condition"]["op"] + " " + str(plan["condition"]["count"]),
        "rules_matched": len(group["matches"]),
        "rules_total": len(plan["refs"]),
        "matched_rules": matched_rules,
    }
    #the first and the last event of the group, over all the matched rules
    if first_seen is not None:
        summary_data["first_seen"] = to_iso(first_seen)
    if last_seen is not None:
        summary_data["last_seen"] = to_iso(last_seen)

    return Alert(
        rule_title=rule.title,
        alert_type="correlation",
        rule_id=rule.rule_id,
        rule_level=rule.level,
        source_path=rule.source_path,
        event_count=event_count,
        group_key=group_key,
        hostname=host,
        #Alert.to_dict() uses time_window_end as @timestamp: the moment the rule was evaluated
        timestamp=to_iso(end),
        #the window that was evaluated: [end - L, end)
        time_window_start=to_iso(start),
        time_window_end=to_iso(end),
        rule_tags=rule.rule_tags,
        summary_data=summary_data,
    )


#evaluates one temporal rule on one scheduler window and returns its alerts (one per group that fired).
#raises an exception when the rule cannot be evaluated (opensearch error, too many groups, plan not executable)
def evaluate_temporal(os_connector: Any, events_index: str, rule: RuleRecord,
                      window: Tuple[str, datetime, datetime]) -> List[Alert]:
    plan = rule.correlation_plan
    if plan.get("type") != "temporal":
        raise ValueError(f"{rule.title}: not a temporal plan")
    if plan.get("skip_reason"):
        raise ValueError(f"{rule.title}: rule skipped at import: {plan['skip_reason']}")

    eval_window = evaluation_window(plan, window)
    matches = temporal_matches(os_connector, events_index, plan, eval_window)

    alerts = []
    #sorted: the same answer always gives the alerts in the same order
    for key in sorted(matches):
        alerts.append(temporal_alert(rule, plan, matches[key], eval_window))
    return alerts
