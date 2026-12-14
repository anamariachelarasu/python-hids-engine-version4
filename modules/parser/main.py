import copy
import hashlib
import time
from pathlib import Path
from typing import Any, Dict, Optional, Set, Tuple, List
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import orjson
from modules.opensearch.opensearch import OpenSearchConnector
from modules.parser.alerts import Alert
from modules.parser.config import load_config
from modules.database.rules_db import RuleRecord, RulesDB
from modules.parser.checkpoint import load_checkpoint, save_checkpoint
from modules.parser.correlation_plan import normalize
from modules.parser.temporal import evaluate_temporal, lookback_seconds_of, DISPLAY_AGGREGATION, display_aggregation, display_values
from modules.parser.value_count import evaluate_value_count
from datetime import datetime, timezone, timedelta

#utc datetime -> iso string in ms
def to_iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

#iso string -> timezone-aware utc datetime 
def parse_ts(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)

#builds an atomic alert from a hit returned by opensearch
def make_atomic_alert(rule: RuleRecord, source: Dict[str, Any]) -> Alert:
    ts = (source.get("@timestamp") or source.get("EventTime") or source.get("UtcTime") or source.get("TimeCreated"))

    host = (source.get("Hostname") or source.get("ComputerName"))
    if not host:
        val = source.get("host")
        if isinstance(val, dict):
            host = val.get("name")
        elif isinstance(val, str):
            host = val

    #extract the group_info for later for correlation
    user = source.get("TargetUserName") or source.get("UserName") or source.get("AccountName")
    group_info = {}
    if user:
        group_info["TargetUserName"] = user
    if host:
        group_info["Hostname"] = host

    return Alert(
        rule_title=rule.title,
        alert_type="atomic",
        rule_id=rule.rule_id,
        rule_level=rule.level,
        source_path=rule.source_path,
        timestamp=str(ts) if ts else None,
        hostname=host,
        group_key=group_info if group_info else None,
        rule_tags=rule.rule_tags,
    )

#host, user and timestamp are extracted in one place
def extract_fields(source: Dict[str, Any]) -> Tuple[Optional[str], Optional[str], Optional[str]]:
    ts = (source.get("@timestamp") or source.get("EventTime") or source.get("UtcTime") or source.get("TimeCreated"))
    
    host = (source.get("Hostname") or source.get("ComputerName"))
    if not host:
        val = source.get("host")
        if isinstance(val, dict):
            host = val.get("name")
        elif isinstance(val, str):
            host = val

    #extract the group_info for later for correlation
    user = source.get("TargetUserName") or source.get("UserName") or source.get("AccountName")
    return ts, host, user

def save_parse(value: Any) -> Optional[datetime]:
    try:
        return parse_ts(str(value))
    except (ValueError, TypeError):
        return None

def make_atomic_alerts_grouped(rule: RuleRecord, hits: List[Dict[str, Any]]) -> List[Alert]:
    groups: Dict[Tuple[Optional[str], Optional[str], Dict[str, Any]]] = {}
    
    for hit in hits:
        ts, host, user = extract_fields(hit.get("_source", {}))
        g = groups.setdefault((host, user), {"count": 0, "first": None, "last": None, "ids": []})
        g["count"] += 1
        #we add the first 10 ids in for guidance
        if len(g["ids"]) < 10:
            g["ids"].append(hit.get("_id"))
        dt = save_parse(ts) if ts else None
        if dt:
            if g["first"] is None or dt < g["first"]:
                g["first"] = dt
            if g["last"] is None or dt > g["last"]:
                g["last"] = dt
        
    alerts: List[Alert] = []
    for (host, user), g in groups.items():
        group_info: Dict[str, Any] = {}
        if user:
            group_info["TargetUserName"] = user
        if host:
            group_info["Hostname"] = host
    
        alerts.append(Alert(
            rule_title=rule.title,
            alert_type="atomic",
            rule_id=rule.rule_id,
            rule_level=rule.level,
            source_path=rule.source_path,
            timestamp=to_iso(g["last"]) if g["last"] else None,
            hostname=host,
            group_key=group_info if group_info else None,
            rule_tags=rule.rule_tags,
            event_count=g["count"],
            time_window_start=to_iso(g["first"]) if g["first"] else None,
            time_window_end=to_iso(g["last"]) if g["last"] else None,
            summary_data={"sample_event_ids": g["ids"]},
        ))
    return alerts

#builds a correlation alert from an aggregation bucket
def make_correlation_alert(rule: RuleRecord, bucket: Dict[str, Any], time_window_start: Optional[str] = None, time_window_end: Optional[str] = None,) -> Alert:
    keys = bucket.get("key", [])
    if not isinstance(keys, (list, tuple)):
        keys = [keys]

    group_info: Dict[str, Any] = {}
    for idx, field_name in enumerate(rule.group_fields):
        if idx < len(keys):
            group_info[field_name] = keys[idx]

    host = (group_info.get("Hostname") or group_info.get("ComputerName") or group_info.get("host.name") or group_info.get("host"))

    event_count = int(bucket.get("doc_count", 0))
    return Alert(
        rule_title=rule.title,
        alert_type="correlation",
        rule_id=rule.rule_id,
        rule_level=rule.level,
        source_path=rule.source_path,
        event_count=event_count,
        group_key=group_info,
        hostname=str(host) if host else None,
        description=getattr(rule, "description", None),
        timestamp=time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        time_window_start=time_window_start,
        time_window_end=time_window_end,
        rule_tags=rule.rule_tags,
    )

#how far back a correlation must look
def loopback_seconds(rule: RuleRecord, window: Tuple[str, datetime, datetime]) ->int:
    _, start, end = window
    scheduler_window = int((end-start).total_seconds())
    #return its own timespan but never less than the scheduler window
    return max(rule.timespan_seconds or 0, scheduler_window)

#the window used for a correlation rule: [end - lookback, end)
def correlation_windows(rule: RuleRecord, window: Tuple[str, datetime, datetime]) -> Tuple[str, Any]:
    time_field, _, end = window
    return (time_field, end - timedelta(seconds=loopback_seconds(rule, window)), end)

#atomic rules: same query, but returns up to 10000 hits and the real total
def atomic_query(rule: RuleRecord, window: Tuple[str, datetime, datetime]) -> Dict[str, Any]:
    body = query(rule, window)
    body["size"] = 10000
    body["track_total_hits"] = True
    return body

#the stored query has no time filter, so it is added here at run time
def query(rule: RuleRecord, window: Optional[Tuple[str, datetime, datetime]] = None) -> Dict[str, Any]:
    #deepcopy so the record is not modified between runs
    body = copy.deepcopy(rule.query_body)
    if window:
        time_field, start, end = window
        filters = body.setdefault("query", {}).setdefault("bool", {}).setdefault("filter", [])
        filters.append({
            "range": {
                time_field: {
                    "gte": to_iso(start),
                    "lt": to_iso(end)
                }
            }
        })
    return body

#the fields an event_count aggregation groups on, read from the stored query_body:
#  {"multi_terms": {"terms": [{"field": "SourceImage.lower"}, {"field": "TargetImage.lower"}]}} -> ["SourceImage.lower", "TargetImage.lower"]
#  {"terms": {"field": "Hostname.lower"}}                                                    -> ["Hostname.lower"]
#  {"value_count": {"field": "_id"}} (no group-by)                                            -> []
def event_count_fields(aggregation: Dict[str, Any]) -> List[str]:
    fields = []
    if "multi_terms" in aggregation:
        for term in aggregation["multi_terms"]["terms"]:
            fields.append(term["field"])
    elif "terms" in aggregation:
        fields.append(aggregation["terms"]["field"])
    return fields


#the request of an event_count rule for one window: the stored query on [end - lookback, end), plus a sub-aggregation
#that returns the first event of every group, so the alert can show the values as written in the events
#(the buckets are grouped on ".lower" and their keys are in lower case; see temporal.display_aggregation)
def event_count_query(rule: RuleRecord, window: Tuple[str, datetime, datetime]) -> Dict[str, Any]:
    counted_window = correlation_windows(rule, window)
    body = query(rule, counted_window)
    aggregation = body.get("aggs", {}).get("correlation_buckets", {})
    fields = event_count_fields(aggregation)
    if fields:
        aggregation["aggs"] = {DISPLAY_AGGREGATION: display_aggregation(fields, counted_window[0])}
    return body


#the bucket of an event_count answer with its key replaced by the values as written in the first event.
#example: key ["c:\windows\system32\svchost.exe", "c:\windows\system32\svchost.exe"]
#      -> key ["C:\windows\system32\svchost.exe", "C:\windows\System32\svchost.exe"]
def bucket_with_display_key(bucket: Dict[str, Any], fields: List[str]) -> Dict[str, Any]:
    keys = bucket.get("key", [])
    if not isinstance(keys, (list, tuple)):
        keys = [keys]           #terms (one field) returns one value, multi_terms a list
    result = dict(bucket)
    result["key"] = display_values(bucket, fields, list(keys))
    return result


def execute_search(os_connector: OpenSearchConnector, events_index: str, rule: RuleRecord, query_body: Dict[str, Any]) -> Tuple[RuleRecord, Optional[Dict[str, Any]], Optional[Exception]]:
    for attempt in range(2):    
        #worker performs pure network i/o against opensearch
        try:
            resp = os_connector.search(events_index, query_body)
            return rule, resp, None
        except Exception as e:
            if attempt == 1:
                return rule, None, e
            time.sleep(0.5) #break before attempting again

#fixed document _id of an alert: the same window processed again (after a failed delivery, or after a restart
#before the checkpoint was saved) produces the same ids, so opensearch overwrites the alerts instead of duplicating them
def alert_doc_id(alert: Alert, events_index: str, window: Tuple[str, datetime, datetime]) -> str:
    _, start, end = window
    identity = {
        "events_index": events_index,
        "alert_type": alert.alert_type,
        "rule": alert.rule_id or alert.rule_title,
        "source_path": alert.source_path,
        "window": [to_iso(start), to_iso(end)],
        "group": alert.group_key or {},
    }
    return hashlib.sha1(orjson.dumps(identity, option=orjson.OPT_SORT_KEYS, default=str)).hexdigest()

#appends one line per failed rule to a jsonl file, so the gaps in detection are visible later
def record_failed_windows(path: str | Path, window: Tuple[str, datetime, datetime], failures: List[Dict[str, Any]]) -> None:
    if not failures:
        return
    _, start, end = window
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    now = to_iso(datetime.now(timezone.utc))
    with open(p, "ab") as file:
        for f in failures:
            entry = {"window_start": to_iso(start), "window_end": to_iso(end), **f, "recorded_at": now}
            file.write(orjson.dumps(entry, option=orjson.OPT_APPEND_NEWLINE))
    
#sends the alerts of one window to opensearch: True only if none of them is left undelivered.
#alerts refused for good (e.g. mapping error) are counted in stats["rejected"] and do not block the window,
#because processing the window again would not change the answer
def deliver_alerts(os_connector: OpenSearchConnector, alerts: List[Alert], events_index: str, window: Tuple[str, datetime, datetime], stats: Dict[str, int]) -> bool:
    for alert in alerts:
        res = os_connector.buffer_alert(alert.to_dict(), doc_id=alert_doc_id(alert, events_index, window))
        if res is not None:
            stats["rejected"] += res.rejected

    #the last flush also sends again what an automatic flush above had to put back
    res = os_connector.flush()
    stats["rejected"] += res.rejected
    if not res.ok:
        stats["undelivered"] = res.pending
        #the window will be processed again and will produce these alerts again (with the same ids)
        os_connector.discard_buffer()
        return False
    return True

#the (rule, reason) pairs already printed. the scheduler reloads the rules at every tick, so without this the same
#reason would be printed every minute
REPORTED_SKIPS: Set[Tuple[str, str]] = set()


#splits the correlation rules into the ones run as event_count, the ones run as temporal and the ones skipped.
#example: [Many failed logons, Brute force followed by privileged logon, Many accounts failing on one host]
#      -> ([Many failed logons], [Brute force followed by privileged logon], [Many accounts failing on one host])
def split_correlation_rules(correlation_rules: List[RuleRecord]) -> Tuple[List[RuleRecord], List[RuleRecord], List[RuleRecord]]:
    event_count_rules = []
    temporal_rules = []
    skipped_rules = []
    for rule in correlation_rules:
        plan = rule.correlation_plan or {}
        plan_type = plan.get("type", "event_count")
        if plan.get("skip_reason"):
            skipped_rules.append(rule)
        elif plan_type == "event_count":
            event_count_rules.append(rule)
        elif plan_type in ("temporal", "value_count"):
            temporal_rules.append(rule)
        else:
            #a type this engine does not know, even without a skip reason: it cannot be run either
            skipped_rules.append(rule)
    return event_count_rules, temporal_rules, skipped_rules


#why a rule is skipped: the reason written at import, or the unknown type
def skip_reason_of(rule: RuleRecord) -> str:
    plan = rule.correlation_plan or {}
    if plan.get("skip_reason"):
        return str(plan["skip_reason"])
    return "correlation type " + str(plan.get("type")) + " is not supported"


#prints "skipped: <title> | <reason>" once per rule and reason, for as long as the program runs
def report_skipped_rules(skipped_rules: List[RuleRecord]) -> None:
    for rule in skipped_rules:
        identity = rule.rule_id if rule.rule_id else rule.title
        reason = skip_reason_of(rule)
        if (identity, reason) in REPORTED_SKIPS:
            continue
        REPORTED_SKIPS.add((identity, reason))
        print(f"skipped: {rule.title} | {reason}")

#one evaluator per plan type; both return a list of Alert for one scheduler window
def evaluate_plan_rule(os_connector: OpenSearchConnector, events_index: str, rule: RuleRecord, window: Tuple[str, datetime, datetime]) -> List[Alert]:
    plan_type = (rule.correlation_plan or {}).get("type")
    if plan_type == "temporal":
        return evaluate_temporal(os_connector, events_index, rule, window)
    if plan_type == "value_count":
        return evaluate_value_count(os_connector, events_index, rule, window)
    raise ValueError(f"{rule.title}: plan type {plan_type} cannot be evaluated")

#runs in a worker thread: one temporal rule on one window -> (rule, alerts, error).
#like execute_search, a failed evaluation is tried once more after a short pause 
#the error is returned, not raised, so one rule that fails cannot stop the others
def execute_temporal(os_connector: OpenSearchConnector, events_index: str, rule: RuleRecord, window: Tuple[str, datetime, datetime]) -> Tuple[RuleRecord, Optional[List[Alert]], Optional[Exception]]:
    for attempt in range(2):
        try:
            alerts = evaluate_plan_rule(os_connector, events_index, rule, window)
            return rule, alerts, None
        except Exception as e:
            if attempt == 1:
                return rule, None, e
            time.sleep(0.5)


#the cooldown key of a temporal alert: (rule, group), with the values of the group NORMALIZED.
#temporal.py joins the groups of its rules without caring about upper/lower case ("Admin" = "admin") and shows the
#values of the first rule that has the group, so the values shown can change from one window to the next while the
#group stays the same; the key must not change with them.
#example: rule "Failed logon followed by privileged logon", group_key {"user": "Carol", "Hostname": "WS03"}
#      -> ("Failed logon followed by privileged logon", (("Hostname", "ws03"), ("user", "carol")))
def temporal_cooldown_key(rule: RuleRecord, alert: Alert) -> Tuple[str, Tuple[Tuple[str, str], ...]]:
    rule_identifier = rule.rule_id if rule.rule_id else rule.title
    group_items = []
    if alert.group_key:
        for name in alert.group_key:
            group_items.append((name, normalize(alert.group_key[name])))
    group_items.sort()
    return (rule_identifier, tuple(group_items))


#evaluates all given rules on one time window: returns (stats, ok)
#the window is all-or-nothing: its alerts are only collected while the rules run, and they are written to the local file
#(and the correlation cooldowns are kept) only after all of them reached opensearch. otherwise ok=False, the caller
#does not move the checkpoint, and the window is processed again later with nothing lost or suppressed
def run_window(os_connector: OpenSearchConnector, events_index: str, executor: ThreadPoolExecutor, atomic_rules: List[RuleRecord], correlation_rules: List[RuleRecord],
               window: Tuple[str, datetime, datetime], out, cooldown: Dict[str, datetime], failures: Optional[List[Dict[str, Any]]] = None) -> Tuple[Dict[str, int], bool]:
    stats = {"queried": 0, "failed": 0, "atomic": 0, "corr": 0, "suppressed": 0, "rejected": 0, "undelivered": 0}
    window_alerts: List[Alert] = []

    #atomic rules (the time filter is added here)
    atomic_futures = [executor.submit(execute_search, os_connector, events_index, r, atomic_query(r, window)) for r in atomic_rules]

    for f in as_completed(atomic_futures):
        rule, resp, err = f.result()
        if err is not None or resp is None:
            stats["failed"] += 1
            print(f"failed: {rule.title} | {str(err)[:150]}")
            if failures is not None:
                failures.append({
                    "rule_title": rule.title,
                    "rule_id": rule.rule_id,
                    "rule_type": rule.rule_type,
                    "error": str(err)[:300],
                })
            continue
        stats["queried"] += 1
        hits = resp.get("hits", {}).get("hits", [])

        total = resp.get("hits", {}).get("total", {}).get("value", len(hits))
        if total > len(hits):
            print(f"warning: {rule.title} matched {total} events, only {len(hits)} were grouped")

        for alert in make_atomic_alerts_grouped(rule, hits):
            stats["atomic"] += 1
            window_alerts.append(alert)

    #correlation rules
    w_end = window[2] #end

    expired_keys = []
    for k, expires in cooldown.items():
        if expires <= w_end:
            expired_keys.append(k)

    for k in expired_keys:
        del cooldown[k]

    #cooldowns started in this window, kept only if the window is delivered
    #(otherwise the retry of the window would suppress its own correlation alerts)
    new_cooldowns: Dict[Tuple, datetime] = {}

    #stage 5: event_count rules run their stored query, temporal rules run through temporal.py, the others are skipped
    event_count_rules, temporal_rules, skipped_rules = split_correlation_rules(correlation_rules)
    report_skipped_rules(skipped_rules)

    corr_futures = [executor.submit(execute_search, os_connector, events_index, r, event_count_query(r, window)) for r in event_count_rules]

    #the temporal rules are submitted now too, so they run in the worker threads at the same time as the event_count
    #requests (one temporal rule = several requests one after the other, see temporal.py)
    temporal_futures = []
    for rule in temporal_rules:
        temporal_futures.append(executor.submit(execute_temporal, os_connector, events_index, rule, window))

    for f in as_completed(corr_futures):
        rule, resp, err = f.result()
        if err is not None or resp is None:
            stats["failed"] += 1
            print(f"failed: {rule.title} | {str(err)[:150]}")
            
            if failures is not None:
                failures.append({
                    "rule_title": rule.title,
                    "rule_id": rule.rule_id,
                    "rule_type": rule.rule_type,
                    "error": str(err)[:300],
                })
            
            continue
        stats["queried"] += 1

        min_limit = rule.threshold_count or 1
        agg_data = resp.get("aggregations", {}).get("correlation_buckets", {})

        # handle both grouped aggregations ('buckets') and ungrouped value_count ('value')
        if "buckets" in agg_data:
            buckets = agg_data["buckets"]
        elif "value" in agg_data and int(agg_data["value"]) >= min_limit:
            buckets = [{"key": [], "doc_count": int(agg_data["value"])}]
        else:
            buckets = []

        lookback = loopback_seconds(rule, window)

        #the alert must show the window the events were counted in: [end - lookback, end), the same as the query
        #(correlation_windows), not the scheduler window. example: timespan 5m, interval 2m, end 02:57:26
        #   -> 02:52:26 -> 02:57:26 (5 minutes), not 02:55:26 -> 02:57:26 (2 minutes)
        _, counted_start, counted_end = correlation_windows(rule, window)
        fields = event_count_fields(rule.query_body.get("aggs", {}).get("correlation_buckets", {}))

        for b in buckets:
            #the key of the bucket is in lower case (".lower"): the alert shows the first event's spelling
            if fields:
                b = bucket_with_display_key(b, fields)
            corr_alert = make_correlation_alert(rule, b, time_window_start=counted_start, time_window_end=counted_end)

            #the same group stays above the threshold on the next ticks (the lookback windows overlap)
            #so it is alerted once and then silenced until its events leave the lookback window.
            #the values are normalized: the spelling shown comes from the FIRST event of the window, and as the window
            #moves on, the first event (and its spelling) can change. "System32" in one window and "system32" in the
            #next are the same group and must find the same cooldown (as temporal_cooldown_key does)
            rule_identifier = rule.rule_id if rule.rule_id else rule.title
            group_items = []
            if corr_alert.group_key:
                for k, v in corr_alert.group_key.items():
                    group_items.append((k, normalize(v)))
            group_items.sort()
            key = (rule_identifier, tuple(group_items))    
            
            expires = new_cooldowns.get(key) or cooldown.get(key)
            if expires is not None and w_end < expires:
                stats["suppressed"] += 1
                continue
            new_cooldowns[key] = w_end + timedelta(seconds=lookback)

            stats["corr"] += 1
            window_alerts.append(corr_alert)

    #temporal rules (stage 5): the same failure handling and the same cooldown as the event_count rules above
    for future in as_completed(temporal_futures):
        rule, alerts, err = future.result()
        if err is not None or alerts is None:
            stats["failed"] += 1
            print(f"failed: {rule.title} | {str(err)[:150]}")
            if failures is not None:
                failures.append({
                    "rule_title": rule.title,
                    "rule_id": rule.rule_id,
                    "rule_type": rule.rule_type,
                    "error": str(err)[:300],
                })
            continue
        stats["queried"] += 1

        #L = max(timespan, scheduler window): the rule keeps firing for a group while the events that made it fire are
        #inside [end - L, end), so the group is alerted once and then silenced for L
        lookback = lookback_seconds_of(rule.correlation_plan, window)

        for alert in alerts:
            key = temporal_cooldown_key(rule, alert)
            expires = new_cooldowns.get(key) or cooldown.get(key)
            if expires is not None and w_end < expires:
                stats["suppressed"] += 1
                continue
            new_cooldowns[key] = w_end + timedelta(seconds=lookback)

            stats["corr"] += 1
            window_alerts.append(alert)

    #no rule could be queried (opensearch unreachable?): the window is processed again later
    if stats["queried"] == 0 and stats["failed"] > 0:
        return stats, False

    #the window counts as processed only when all its alerts reached opensearch
    if not deliver_alerts(os_connector, window_alerts, events_index, window, stats):
        return stats, False

    for alert in window_alerts:
        out.write(alert.to_json())
    cooldown.update(new_cooldowns)
    return stats, True

def main(output_dir: str | Path,
         events_index: str = "windows-events",
         schema: str = "native",
         interval: int = 60,
         lag: int = 5,
         start_from: str = "now",
         checkpoint_path: str | Path = "data/checkpoint.json",
         time_field: str = "@timestamp",
         once: bool = False,
         use_opensearch: bool = False,
         ingest_file_path: Optional[str | Path] = None,
         rule_limit: Optional[int] = None,
         workers: int = 10,
         db_path: Optional[str | Path] = None,
         failed_windows_path: Optional[str | Path] = "data/failed_rules/failed_windows_path.jsonl"
        ):
    step = timedelta(seconds=interval)
    lag_delta = timedelta(seconds=lag)
    db = RulesDB(db_path) if db_path else RulesDB()

    #step 1 -- load opensearch configuration from config.json
    cfg = load_config()
    enable_os = use_opensearch or cfg.enabled
    os_connector: Optional[OpenSearchConnector] = None
    os_online = False

    if enable_os:
        os_connector = (OpenSearchConnector(url=cfg.url, index_name=cfg.alerts_index, username=cfg.username,password=cfg.password, bearer_token=cfg.bearer_token, pool_size=max(50, workers*2), ))

        if os_connector.ping():
            os_online  = True
            os_connector.init_index()
            print(f"Connected to OpenSearch ({cfg.url}) | Alert Index: {cfg.alerts_index}")

            #the template of the events index must exist before the index is created (before the ingest below):
            #it gives every string field a lowercase subfield "<field>.lower" used for case-insensitive grouping
            if not os_connector.init_events_template(events_index):
                print(f"warning: the index template for {events_index} could not be created")
            elif os_connector.events_index_has_lower_fields(events_index) is False:
                #the index existed before the template: its mapping has no ".lower" fields until it is migrated
                print(f"Note: {events_index} was created before its index template and has no .lower fields yet; "
                      f"migrate it with: python -m modules.opensearch.migrate_events_index {events_index}")
        else:
            print("warning: Opensearch doesn't respond.")

    #abort execution if opensearch is disabled or unreachable
    if not os_online or os_connector is None:
        print("requirement unsatisfied: an active opensearch connection")
        if os_connector is not None:
            os_connector.close()
        return

    #step 2 -- ingest raw events file if requested
    if ingest_file_path and os_connector:
        p = Path(ingest_file_path)
        ingest = os_connector.ingest_file(events_index, p)
        print(f"ingested {ingest} events into {events_index}")
        #useful for allowing opensearch to refresh
        time.sleep(1)

    cursor = load_checkpoint(checkpoint_path)
    if cursor is None:
        if start_from.lower() == "now":
            cursor = datetime.now(timezone.utc) - lag_delta
        else:
            cursor = parse_ts(start_from)

        save_checkpoint(cursor, checkpoint_path)
        print(f"no checkpoint found, starting from {to_iso(cursor)}")
    else:
        print(f"resuming from checkpoint {to_iso(cursor)}")

    #output file, with a timestamp for each run
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    run_timestamp = time.strftime("%Y%m%d_%H%M%S")
    output_path = out_dir / f"alerts_{run_timestamp}.jsonl"

    executor = ThreadPoolExecutor(max_workers=workers)
    cooldowns: Dict[Tuple, datetime] = {}

    #step 4 -- scheduler loop
    try:
        while True:
            #events newer than (low-lag) are not processed yet
            h = datetime.now(timezone.utc) - lag_delta

            #rules are reloaded every tick, so enabling/disabling a rule takes effect without a restart
            active_rules = db.get_active_rules(schema=schema)

            atomic_rules = []
            correlation_rules = []

            for r in active_rules:
                if r.rule_type == "atomic":
                    atomic_rules.append(r)
                elif r.rule_type == "correlation":
                    correlation_rules.append(r)

            if rule_limit is not None:
                atomic_rules = atomic_rules[:rule_limit]
            ok = True

            with open(output_path, "ab") as out:
            #catch-up: process every complete window between the checkpoint and the horizon, in order
                while cursor + step <= h:
                    window = (time_field, cursor, cursor + step)
                    t0 = time.perf_counter()

                    failures: List[Dict[str, Any]] = []
                    stats, ok = run_window(os_connector, events_index, executor, atomic_rules, correlation_rules, window, out, cooldowns, failures)

                    if not ok:
                        if stats["undelivered"]:
                            reason = f"{stats['undelivered']} alerts could not be sent to opensearch"
                        else:
                            reason = "no rule could be queried (opensearch unreachable?)"
                        print(f"window [{to_iso(window[1])}, {to_iso(window[2])}) not processed: {reason}, will retry")
                        break

                    
                    record_failed_windows(failed_windows_path, window, failures)
                    #the checkpoint moves only after the window was fully processed and its alerts were delivered
                    cursor = cursor + step
                    save_checkpoint(cursor, checkpoint_path)
                    rejected = f" rejected_by_opensearch={stats['rejected']}" if stats["rejected"] else ""
                    print(f"[{to_iso(window[1])} -> {to_iso(window[2])}) rules={stats['queried']} failed={stats['failed']} "
                          f"atomic_alerts={stats['atomic']} correlated_alerts={stats['corr']}{rejected} time={time.perf_counter() - t0:.2f}s")
            if once:
                break

            if not ok:
                #back off a little, so an outage does not turn into a busy loop
                time.sleep(min(30, interval))
                continue

            #sleep until the next window is complete
            due = cursor + step + lag_delta
            time.sleep(max(0.0, (due - datetime.now(timezone.utc)).total_seconds()))

    except KeyboardInterrupt:
        print("stopped by user")
    finally:
        executor.shutdown(wait=True)
        os_connector.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="hids detection engine")
    parser.add_argument("output_dir", help="path to alerts directory")
    parser.add_argument("--opensearch", action="store_true", help="activates the alert export in opensearch( settings read in config.json)")
    parser.add_argument("--events-index", default="windows-events", help="OpenSearch index with log events (default: windows-events)")
    parser.add_argument("--ingest-file", default=None, help="Path to .jsonl file to ingest into events index first")
    parser.add_argument("--limit", type=int, default=None, help="limit number of atomic rules to run")
    parser.add_argument("--schema", choices=["native", "ecs"], default="native")
    parser.add_argument("--workers", type=int, default=4, help="number of parallel query workers (default: 4)")
    parser.add_argument("--db-path", default=None, help="path to sqlite rules database (default: data/rules.db)")
    parser.add_argument("--interval", type=int, default=120, help="window size and schedule period in seconds")
    parser.add_argument("--lag", type=int, default=30, help="safety delay in seconds: window end at (now-lag)")
    parser.add_argument("--checkpoint", default="data/checkpoint.json", help="path to the checkpoint file")
    parser.add_argument("--time-field", default="@timestamp", help="field used for the time window")
    parser.add_argument("--once", action="store_true", help="process all pending windows once and exit")
    parser.add_argument("--failed-windows", default="data/failed_rules/failed_windows_path.jsonl", help="file where failed (rule, window) pairs are recorded")

    #one time used
    parser.add_argument("--start-from", default="now", help="only used when there is no checkpoint")

    args = parser.parse_args()

    main(output_dir=args.output_dir,
         events_index=args.events_index,
         schema=args.schema,
         interval=args.interval,
         lag=args.lag,
         start_from=args.start_from,
         checkpoint_path=args.checkpoint,
         time_field=args.time_field,
         once=args.once,
         use_opensearch=args.opensearch,
         ingest_file_path=args.ingest_file,
         rule_limit=args.limit,
         workers=args.workers,
         db_path=args.db_path,
         failed_windows_path=args.failed_windows
         )
