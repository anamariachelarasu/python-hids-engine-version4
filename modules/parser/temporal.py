#evaluates temporal correlation rules at run time, from the plan stored in rules.db (see correlation_plan.py)
#stage 3: the referenced rules are atomic rules.
#stage 4: a referenced rule can also be another correlation (chaining), evaluated on the ticks of the scheduler.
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
#chaining (stage 4)
#  a referenced correlation (e.g. "many_failed" = at least 5 failed logons in 5 minutes) does not "have events": it
#  FIRES at a tick of the scheduler. the event_count "many_failed" fires at the tick e for a group when that group has
#  at least 5 events in ITS OWN window [e - L_child, e).
#  for the parent, evaluated at the tick E, the referenced correlation counts as matched when it fired at one of the
#  ticks E, E - step, E - 2*step, ... that are inside (E - L_parent, E]. these are exactly the alerts the child rule
#  would have given on its own on those ticks, so the parent sees the same thing whether the child is enabled or not.
#
#ticks and histogram (stage 4)
#  evaluating the child separately at every tick would cost one query per tick (10 ticks for 10 minutes, and many
#  more for a chain of several levels). instead, ONE query per rule returns a histogram: the number of events of every
#  group in every time bucket of g seconds. the window of any tick is then a sum of whole buckets, done in python.
#  g = gcd(step, L) (greatest common divisor): the longest bucket that divides both the distance between two ticks and
#  the length of the window, so that no window starts or ends in the middle of a bucket.
#  example: step 60 s, L 300 s -> g = 60 s; step 60 s, L 90 s -> g = 30 s.
#  the buckets must start at E, E - g, E - 2g, ...: opensearch starts them at multiples of g counted from
#  1970-01-01, and "offset" (E mod g) moves them to the right place.
#
#nested chains (stage 4)
#  a referenced temporal correlation is evaluated on its ticks in the same way: its atomic rules through a histogram,
#  its own referenced correlations recursively (one level deeper). the plans of the children are embedded in the plan
#  of the parent (stage 2), so nothing is read from rules.db: a disabled child is still evaluated as a dependency.
#  the child groups by its own fields; plan["refs"][i]["project"] tells which positions of the child key form the
#  parent key: child key ("admin", "dc01") with project [1] -> parent key ("dc01",).
#
#errors
#  a failed sub-query (opensearch error, too many groups) raises an exception: the rule is NOT evaluated for this
#  window, because a join with a missing part could raise false alerts or miss real ones. the caller (main.run_window,
#  stage 5) records the error in "failures", like for any other rule.
import math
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

#the moment from which opensearch counts dates (milliseconds since 1970-01-01 00:00 UTC)
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


#--------------------------------------------------------------------------------------------------------------------
#time
#--------------------------------------------------------------------------------------------------------------------

#utc datetime -> iso string in ms, e.g. "2026-01-01T10:00:00.000Z"
#(the same format as main.to_iso; main.py imports this module, so this module cannot import main.py)
def to_iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


#utc datetime -> milliseconds since 1970-01-01, as an integer.
#computed with whole durations (no floating point), so the result is exact: 10:10:00 -> 1767262200000
def epoch_ms(ts: datetime) -> int:
    return (ts - EPOCH) // timedelta(milliseconds=1)


#milliseconds since 1970-01-01 -> utc datetime: 1767262200000 -> 2026-01-01 10:10:00
def from_epoch_ms(ms: int) -> datetime:
    return EPOCH + timedelta(milliseconds=ms)


#L = max(timespan of the rule, length of the scheduler window), in seconds
def plan_lookback(plan: Dict[str, Any], step_seconds: int) -> int:
    plan_seconds = int(plan.get("lookback") or 0)
    if plan_seconds > step_seconds:
        return plan_seconds
    return step_seconds


#the same L, from the scheduler window = (time_field, start, end), e.g. ("@timestamp", 10:09:00, 10:10:00)
def lookback_seconds_of(plan: Dict[str, Any], window: Tuple[str, datetime, datetime]) -> int:
    _, start, end = window
    scheduler_seconds = int((end - start).total_seconds())
    return plan_lookback(plan, scheduler_seconds)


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


#adds events to a summary {"count": n, "first_seen": datetime, "last_seen": datetime} (the summary is changed in place)
def add_to_summary(summary: Dict[str, Any], count: int, first_seen: Optional[datetime], last_seen: Optional[datetime]) -> None:
    summary["count"] = summary["count"] + count
    summary["first_seen"] = earlier(summary["first_seen"], first_seen)
    summary["last_seen"] = later(summary["last_seen"], last_seen)


#--------------------------------------------------------------------------------------------------------------------
#ticks (stage 4)
#--------------------------------------------------------------------------------------------------------------------

#how many ticks of the scheduler are inside (end - span, end]: the ticks end, end - step, end - 2*step, ...
#example: span 600 s, step 60 s -> 10 ticks (end, end - 60 s, ..., end - 540 s); end - 600 s is outside
def tick_count(span_seconds: int, step_seconds: int) -> int:
    count = 0
    while count * step_seconds < span_seconds:
        count = count + 1
    if count < 1:
        count = 1
    return count


#the last "count" ticks up to end, from the oldest to the newest:
#ticks_ending_at(10:10, 3, 60) -> [10:08, 10:09, 10:10]
#the ticks are rounded down to the millisecond, like the times sent to opensearch (to_iso), so a tick and the start
#of a histogram bucket can be compared exactly
def ticks_ending_at(end: datetime, count: int, step_seconds: int) -> List[datetime]:
    end_ms = epoch_ms(end)
    ticks = []
    for number in range(count):
        tick_ms = end_ms - number * step_seconds * 1000
        ticks.append(from_epoch_ms(tick_ms))
    ticks.reverse()
    return ticks


#length of the histogram buckets: the greatest common divisor of the scheduler step and the lookback.
#then every window [tick - lookback, tick) is made of whole buckets. gcd(60, 300) = 60, gcd(60, 90) = 30
def histogram_granularity(step_seconds: int, lookback_seconds: int) -> int:
    return math.gcd(step_seconds, lookback_seconds)


#--------------------------------------------------------------------------------------------------------------------
#requests to opensearch
#--------------------------------------------------------------------------------------------------------------------

#the events of a rule inside [start, end) (the same query_string options as the stored rules)
def events_filters(query: str, time_field: str, start: datetime, end: datetime) -> List[Dict[str, Any]]:
    return [
        {"query_string": {"query": query, "analyze_wildcard": True, "default_operator": "AND"}},
        {"range": {time_field: {"gte": to_iso(start), "lt": to_iso(end)}}},
    ]


#the first and the last event of a group (shown in the alert)
def time_aggregations(time_field: str) -> Dict[str, Any]:
    return {
        "first_seen": {"min": {"field": time_field}},
        "last_seen": {"max": {"field": time_field}},
    }


#one "source" per group-by field. the names f0, f1, ... are the positions of the fields in the plan
#(f0 = first group-by field), so the key of a group can be read back in the right order
def terms_sources(fields: List[str]) -> List[Dict[str, Any]]:
    sources = []
    for position in range(len(fields)):
        source_name = "f" + str(position)
        sources.append({source_name: {"terms": {"field": fields[position]}}})
    return sources


#the opensearch request for one referenced atomic rule, on one window (one page).
#ref = the entry of the plan for that rule: {"kind": "atomic", "rule_id", "query", "fields", "source_fields"}
#after_key = None for the first page, then the "after_key" of the previous answer
def atomic_ref_query(ref: Dict[str, Any], eval_window: Tuple[str, datetime, datetime],
                     after_key: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    time_field, start, end = eval_window
    body = {"size": 0, "query": {"bool": {"filter": events_filters(ref["query"], time_field, start, end)}}}

    fields = ref["fields"]
    if len(fields) == 0:
        #no group-by: all the events are one single group, so the number of events is enough
        body["track_total_hits"] = True
        body["aggs"] = time_aggregations(time_field)
        return body

    composite = {"size": COMPOSITE_PAGE_SIZE, "sources": terms_sources(fields)}
    if after_key is not None:
        composite["after"] = after_key

    body["aggs"] = {"groups": {"composite": composite, "aggs": time_aggregations(time_field)}}
    return body


#the opensearch request for a histogram (stage 4): the events of a query in [start, end), grouped by the fields AND
#by time buckets of granularity_seconds (one page of a composite aggregation).
#the time source is named "t"; its value in a bucket key is the start of the time bucket, in ms since 1970-01-01
def histogram_query(query: str, fields: List[str], time_field: str, start: datetime, end: datetime,
                    granularity_seconds: int, after_key: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    #opensearch starts the buckets at multiples of the granularity counted from 1970-01-01; the offset moves them so
    #that one bucket starts exactly at "end" (and therefore at every tick and at every window start)
    granularity_ms = granularity_seconds * 1000
    offset_ms = epoch_ms(end) % granularity_ms

    sources = terms_sources(fields)
    sources.append({"t": {"date_histogram": {
        "field": time_field,
        "fixed_interval": str(granularity_seconds) + "s",
        "offset": str(offset_ms) + "ms",
    }}})

    composite = {"size": COMPOSITE_PAGE_SIZE, "sources": sources}
    if after_key is not None:
        composite["after"] = after_key

    return {
        "size": 0,
        "query": {"bool": {"filter": events_filters(query, time_field, start, end)}},
        "aggs": {"groups": {"composite": composite, "aggs": time_aggregations(time_field)}},
    }


#--------------------------------------------------------------------------------------------------------------------
#step 1 (stage 3) -- one referenced atomic rule: which groups have events of it in the window
#--------------------------------------------------------------------------------------------------------------------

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
    add_to_summary(groups[key], doc_count, first_seen, last_seen)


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


#--------------------------------------------------------------------------------------------------------------------
#chaining (stage 4) -- the activity of a rule over several ticks
#
#activity = {normalized key: {"values": [values as written in the events],
#                             "ticks": {tick (datetime): {"count": n, "first_seen": datetime, "last_seen": datetime}}}}
#"ticks" holds only the ticks at which the rule is active for the key:
#  an atomic rule  : its window before the tick has at least one event of the group
#  a correlation   : it fired at that tick for the group
#example: {("admin", "dc01"): {"values": ["admin", "DC01"],
#                             "ticks": {10:05: {"count": 5, ...}, 10:06: {"count": 5, ...}}}}
#--------------------------------------------------------------------------------------------------------------------

#every (group, time bucket) with events of a query in [start, end):
#  {normalized key: {"values": [...], "buckets": {bucket start (datetime): {"count", "first_seen", "last_seen"}}}}
#example: {("admin", "dc01"): {"values": ["admin", "DC01"], "buckets": {10:01: {"count": 2, ...}, 10:02: {...}}}}
def histogram_groups(os_connector: Any, events_index: str, rule_id: str, query: str, fields: List[str],
                     time_field: str, start: datetime, end: datetime,
                     granularity_seconds: int) -> Dict[Tuple[str, ...], Dict[str, Any]]:
    groups = {}
    after_key = None
    for page_number in range(MAX_COMPOSITE_PAGES):
        body = histogram_query(query, fields, time_field, start, end, granularity_seconds, after_key)
        response = os_connector.search(events_index, body)
        result = response.get("aggregations", {}).get("groups", {})
        buckets = result.get("buckets", [])

        #a bucket looks like {"key": {"f0": "admin", "f1": "DC01", "t": 1767261660000}, "doc_count": 2,
        #                     "first_seen": {"value": ...}, "last_seen": {"value": ...}}
        for bucket in buckets:
            values = []
            for position in range(len(fields)):
                values.append(bucket["key"]["f" + str(position)])
            key = normalized_key(values)
            bucket_start = from_epoch_ms(int(bucket["key"]["t"]))

            if key not in groups:
                groups[key] = {"values": values, "buckets": {}}
            time_buckets = groups[key]["buckets"]
            #"admin" and "ADMIN" in the same time bucket: their events are added together
            if bucket_start not in time_buckets:
                time_buckets[bucket_start] = {"count": 0, "first_seen": None, "last_seen": None}
            add_to_summary(time_buckets[bucket_start], int(bucket.get("doc_count", 0)),
                           time_value(bucket.get("first_seen")), time_value(bucket.get("last_seen")))

        after_key = result.get("after_key")
        if len(buckets) == 0 or after_key is None:
            return groups

    raise RuntimeError(f"referenced rule {rule_id}: more than {COMPOSITE_PAGE_SIZE * MAX_COMPOSITE_PAGES} "
                       f"(group, time bucket) pairs in the window, the group-by is too wide")


#the events of the time buckets that start inside [window_start, window_end), added together.
#None when the window has no event
def window_summary(buckets: Dict[datetime, Dict[str, Any]], window_start: datetime,
                   window_end: datetime) -> Optional[Dict[str, Any]]:
    summary = {"count": 0, "first_seen": None, "last_seen": None}
    for bucket_start in buckets:
        if window_start <= bucket_start and bucket_start < window_end:
            bucket = buckets[bucket_start]
            add_to_summary(summary, bucket["count"], bucket["first_seen"], bucket["last_seen"])
    if summary["count"] == 0:
        return None
    return summary


#the activity of a query on the last tick_number ticks up to end: for every group and every tick, the events of the
#window [tick - lookback, tick). one histogram covers the windows of all the ticks at once.
#condition = None             : active when the window has at least one event (an atomic rule)
#condition = {"op", "count"}  : fired when the number of events of the window meets it (an event_count rule)
def windowed_activity(os_connector: Any, events_index: str, rule_id: str, query: str, fields: List[str],
                      time_field: str, end: datetime, tick_number: int, step_seconds: int, lookback_seconds: int,
                      condition: Optional[Dict[str, Any]]) -> Dict[Tuple[str, ...], Dict[str, Any]]:
    ticks = ticks_ending_at(end, tick_number, step_seconds)
    granularity = histogram_granularity(step_seconds, lookback_seconds)
    lookback = timedelta(seconds=lookback_seconds)

    #from the start of the window of the oldest tick to the newest tick
    histogram = histogram_groups(os_connector, events_index, rule_id, query, fields, time_field,
                                 ticks[0] - lookback, ticks[-1], granularity)

    activity = {}
    for key in histogram:
        buckets = histogram[key]["buckets"]
        active_ticks = {}
        for tick in ticks:
            summary = window_summary(buckets, tick - lookback, tick)
            if summary is None:
                continue
            if condition is not None:
                if not condition_is_met(condition["op"], summary["count"], condition["count"]):
                    continue
            active_ticks[tick] = summary
        if len(active_ticks) > 0:
            activity[key] = {"values": histogram[key]["values"], "ticks": active_ticks}
    return activity


#an atomic rule referenced by a temporal rule evaluated on several ticks: active at a tick when it has events in the
#window of the OWNER (the temporal rule that references it): [tick - owner_lookback, tick)
def atomic_activity(os_connector: Any, events_index: str, ref: Dict[str, Any], time_field: str, end: datetime,
                    tick_number: int, step_seconds: int, owner_lookback: int) -> Dict[Tuple[str, ...], Dict[str, Any]]:
    return windowed_activity(os_connector, events_index, ref["rule_id"], ref["query"], ref["fields"], time_field,
                             end, tick_number, step_seconds, owner_lookback, None)


#an event_count correlation: fires at a tick when the number of events in ITS OWN window [tick - L, tick) meets its
#condition. the query and the fields come from its plan, i.e. from its own stored query_body (stage 2), so it counts
#exactly like the rule running on its own
def event_count_activity(os_connector: Any, events_index: str, plan: Dict[str, Any], time_field: str, end: datetime,
                         tick_number: int, step_seconds: int) -> Dict[Tuple[str, ...], Dict[str, Any]]:
    return windowed_activity(os_connector, events_index, plan["rule_id"], plan["query"], plan["fields"], time_field,
                             end, tick_number, step_seconds, plan_lookback(plan, step_seconds), plan["condition"])


#records at the owner tick one firing of a referenced correlation. several firings can land on the same owner tick
#(several child ticks inside one owner window, or several child groups with the same projected key): the strongest
#count is kept, not the sum, because the windows of a correlation overlap and a sum would count events twice
def keep_strongest(ticks: Dict[datetime, Dict[str, Any]], tick: datetime, info: Dict[str, Any]) -> None:
    if tick not in ticks:
        ticks[tick] = {"count": info["count"], "first_seen": info["first_seen"], "last_seen": info["last_seen"]}
        return
    current = ticks[tick]
    if info["count"] > current["count"]:
        current["count"] = info["count"]
    current["first_seen"] = earlier(current["first_seen"], info["first_seen"])
    current["last_seen"] = later(current["last_seen"], info["last_seen"])


#a correlation referenced by an owner rule evaluated on tick_number ticks up to end. the child counts as matched at an
#owner tick E when it fired at one of its own ticks inside (E - owner_lookback, E].
#returns the activity of the child, with its keys projected on the group-by of the owner (ref["project"])
def chained_activity(os_connector: Any, events_index: str, ref: Dict[str, Any], time_field: str, end: datetime,
                     tick_number: int, step_seconds: int, owner_lookback: int) -> Dict[Tuple[str, ...], Dict[str, Any]]:
    #the child ticks needed by all the owner ticks together: the (tick_number - 1) steps between the owner ticks,
    #plus the owner lookback before the oldest one
    child_span = (tick_number - 1) * step_seconds + owner_lookback
    child_tick_number = tick_count(child_span, step_seconds)
    child_activity = correlation_activity(os_connector, events_index, ref["plan"], time_field, end,
                                          child_tick_number, step_seconds)

    owner_ticks = ticks_ending_at(end, tick_number, step_seconds)
    owner_window = timedelta(seconds=owner_lookback)

    activity = {}
    for child_key in child_activity:
        child = child_activity[child_key]

        #projection: the values of the child key that form the owner key, in the order of the owner's group-by
        values = []
        for position in ref["project"]:
            values.append(child["values"][position])
        key = normalized_key(values)

        for owner_tick in owner_ticks:
            for child_tick in child["ticks"]:
                #(owner_tick - owner_lookback, owner_tick]: the start is excluded, the owner tick itself is included
                if owner_tick - owner_window < child_tick and child_tick <= owner_tick:
                    if key not in activity:
                        activity[key] = {"values": values, "ticks": {}}
                    keep_strongest(activity[key]["ticks"], owner_tick, child["ticks"][child_tick])
    return activity


#a temporal correlation referenced by another correlation: fires at a tick when, for a group, at least N distinct
#referenced rules are active at that tick (the same join and condition as temporal_matches, done at every tick)
def temporal_activity(os_connector: Any, events_index: str, plan: Dict[str, Any], time_field: str, end: datetime,
                      tick_number: int, step_seconds: int) -> Dict[Tuple[str, ...], Dict[str, Any]]:
    lookback = plan_lookback(plan, step_seconds)
    ticks = ticks_ending_at(end, tick_number, step_seconds)

    #step 1: the activity of every referenced rule, on the ticks of this rule
    all_ref_activity = []
    for ref in plan["refs"]:
        if ref["kind"] == "atomic":
            all_ref_activity.append(atomic_activity(os_connector, events_index, ref, time_field, end,
                                                    tick_number, step_seconds, lookback))
        else:
            all_ref_activity.append(chained_activity(os_connector, events_index, ref, time_field, end,
                                                     tick_number, step_seconds, lookback))

    #step 2: the join. joined[key]["per_ref"][i] = the active ticks of plan["refs"][i] for that key ({} = never)
    joined = {}
    for position in range(len(all_ref_activity)):
        ref_activity = all_ref_activity[position]
        for key in ref_activity:
            if key not in joined:
                per_ref = []
                for other_position in range(len(all_ref_activity)):
                    per_ref.append({})
                joined[key] = {"values": ref_activity[key]["values"], "per_ref": per_ref}
            joined[key]["per_ref"][position] = ref_activity[key]["ticks"]

    #step 3: the condition, at every tick
    op = plan["condition"]["op"]
    count = plan["condition"]["count"]
    activity = {}
    for key in joined:
        fired_ticks = {}
        for tick in ticks:
            matched_rules = 0
            summary = {"count": 0, "first_seen": None, "last_seen": None}
            for ref_ticks in joined[key]["per_ref"]:
                if tick in ref_ticks:
                    matched_rules = matched_rules + 1
                    info = ref_ticks[tick]
                    add_to_summary(summary, info["count"], info["first_seen"], info["last_seen"])
            #a group exists at a tick only when at least one rule matched (as for the alerts of the top rule)
            if matched_rules > 0 and condition_is_met(op, matched_rules, count):
                fired_ticks[tick] = summary
        if len(fired_ticks) > 0:
            activity[key] = {"values": joined[key]["values"], "ticks": fired_ticks}
    return activity


#the activity of a referenced correlation, whatever its type (the recursion of the chains goes through here)
def correlation_activity(os_connector: Any, events_index: str, plan: Dict[str, Any], time_field: str, end: datetime,
                         tick_number: int, step_seconds: int) -> Dict[Tuple[str, ...], Dict[str, Any]]:
    if plan.get("type") == "event_count":
        return event_count_activity(os_connector, events_index, plan, time_field, end, tick_number, step_seconds)
    if plan.get("type") == "temporal":
        return temporal_activity(os_connector, events_index, plan, time_field, end, tick_number, step_seconds)
    raise ValueError(f"chained correlation {plan.get('rule_id')}: type {plan.get('type')} cannot be evaluated")


#a correlation referenced directly by the rule being evaluated (one tick: the end of the evaluation window).
#returns the same shape as atomic_ref_groups, so the join of stage 3 does not change:
#  {normalized key: {"values": [...], "count": strongest count, "first_seen": datetime, "last_seen": datetime}}
def correlation_ref_groups(os_connector: Any, events_index: str, ref: Dict[str, Any],
                           eval_window: Tuple[str, datetime, datetime], step_seconds: int) -> Dict[Tuple[str, ...], Dict[str, Any]]:
    time_field, start, end = eval_window
    owner_lookback = int((end - start).total_seconds())
    activity = chained_activity(os_connector, events_index, ref, time_field, end, 1, step_seconds, owner_lookback)

    #one owner tick only: the end of the window
    the_tick = ticks_ending_at(end, 1, step_seconds)[0]
    groups = {}
    for key in activity:
        info = activity[key]["ticks"].get(the_tick)
        if info is None:
            continue
        groups[key] = {
            "values": activity[key]["values"],
            "count": info["count"],
            "first_seen": info["first_seen"],
            "last_seen": info["last_seen"],
        }
    return groups


#the groups of one referenced rule, whatever its kind
def ref_groups(os_connector: Any, events_index: str, ref: Dict[str, Any],
               eval_window: Tuple[str, datetime, datetime], step_seconds: int) -> Dict[Tuple[str, ...], Dict[str, Any]]:
    if ref["kind"] == "atomic":
        return atomic_ref_groups(os_connector, events_index, ref, eval_window)
    return correlation_ref_groups(os_connector, events_index, ref, eval_window, step_seconds)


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
#step_seconds = length of the scheduler window (the distance between two ticks), needed by referenced correlations
def temporal_matches(os_connector: Any, events_index: str, plan: Dict[str, Any],
                     eval_window: Tuple[str, datetime, datetime], step_seconds: int) -> Dict[Tuple[str, ...], Dict[str, Any]]:
    #step 1: one sub-query per referenced rule
    all_ref_groups = []
    for ref in plan["refs"]:
        all_ref_groups.append(ref_groups(os_connector, events_index, ref, eval_window, step_seconds))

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
    #(for a referenced correlation, "count" is the strongest count it reached in a window where it fired)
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

    #the distance between two ticks = the length of the scheduler window
    _, start, end = window
    step_seconds = int((end - start).total_seconds())
    if step_seconds <= 0:
        raise ValueError(f"{rule.title}: empty scheduler window")

    eval_window = evaluation_window(plan, window)
    matches = temporal_matches(os_connector, events_index, plan, eval_window, step_seconds)

    alerts = []
    #sorted: the same answer always gives the alerts in the same order
    for key in sorted(matches):
        alerts.append(temporal_alert(rule, plan, matches[key], eval_window))
    return alerts
