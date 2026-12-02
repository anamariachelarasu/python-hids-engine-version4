#the profiler reports which rules have matching telemetry in the events index right now -- initially it was for loading the
#matching the telemetry and writing into the database and deciding which rules run. I dropped the idea with the thought of not
#overfitting the system just for a specific dataset
#a rule without telemetry today can still match an event tomorrow, so storing the result. The reason i still keep this file is
#because i worked at it and do not want to give it up YET. this report only shows the admin where the coverage gaps are, nothing more.
from modules.opensearch.opensearch import OpenSearchConnector
from typing import Any, Dict, List, Tuple, Set, Optional
from modules.database.rules_db import RuleRecord, RulesDB
from pathlib import Path
from modules.parser.config import load_config
from datetime import datetime, timezone
import argparse
import json

#the index has events from the rule's (channel, event_id)
COVERED = "covered"

#the index has no events the rule could match -> missing log source
NO_TELEMETRY = "no_telemetry"

#the rule has no usable metadata, so nothing can be concluded therefore is unknown
UNKNOWN = "unknown"

#when the same alias belongs to more rules, the most optimistic status wins
STATUS_RANK = {
    NO_TELEMETRY: 0,
    UNKNOWN: 1,
    COVERED: 2
    }

def _agg_query(ch_field: str, eid_field: str) -> Dict[str, Any]:
    return {
        "size": 0,
        "aggs": {
            "by_channel": {
                "terms": {"field": ch_field, "size": 500},
                "aggs": {
                    "by_event_id": {
                        "terms": {"field": eid_field, "size": 1000}
                    }
                },
            }
        },
    }

#query opensearch to extract all existing (channel, event_id) combinations
def fetch_available_telemetry(os_connector: OpenSearchConnector, events_index: str = "windows-events", schema: str = "native") -> Tuple[Set[Tuple[str, int]], Set[str], Set[int]]:
    if schema == "native":
        channel_candidates = ["Channel.keyword", "Channel"]
        event_id_candidates = ["EventID", "EventID.keyword"]
    else:
        channel_candidates = ["winlog.channel", "winlog.channel.keyword", "Channel.keyword", "Channel"]
        event_id_candidates = ["winlog.event_id", "winlog.event_id.keyword"]

    #an unmapped field does not raise an error, it only returns empty buckets,
    #so a candidate pair is accepted only if it also produced event ids
    buckets: List[Dict[str, Any]] = []
    channels_only: List[Dict[str, Any]] = []
    for ch_field in channel_candidates:
        for eid_field in event_id_candidates:
            try:
                resp = os_connector.search(events_index, _agg_query(ch_field, eid_field))
            except RuntimeError:
                #opensearch rejected the field, try the next candidate
                continue

            candidate = resp.get("aggregations", {}).get("by_channel", {}).get("buckets", [])
            if not candidate:
                continue
            if any(b.get("by_event_id", {}).get("buckets") for b in candidate):
                buckets = candidate
                print(f"aggregated using channel='{ch_field}', event_id='{eid_field}'")
                break
            if not channels_only:
                channels_only = candidate
        if buckets:
            break

    if not buckets and channels_only:
        print("warning: event id field could not be resolved, only channels are compared")
        buckets = channels_only

    available_pairs: Set[Tuple[str, int]] = set()
    available_channels: Set[str] = set()
    available_event_ids: Set[int] = set()

    for ch_bucket in buckets:
        ch_name = str(ch_bucket.get("key", "")).strip()
        if not ch_name:
            continue
        available_channels.add(ch_name)

        for eid_bucket in ch_bucket.get("by_event_id", {}).get("buckets", []):
            try:
                eid_int = int(str(eid_bucket.get("key")).strip())
            except (ValueError, TypeError):
                continue
            available_pairs.add((ch_name, eid_int))
            available_event_ids.add(eid_int)

    return available_pairs, available_channels, available_event_ids

#decides if an atomic rule could match any telemetry that exists in the index
def classify_atomic(rule: RuleRecord, available_pairs: Set[Tuple[str, int]], available_channels: Set[str], available_event_ids: Set[int]) -> str:
    src = (rule.target_source or "unknown").lower().strip()
    #channels are compared case-insensitively, like the logsource filter of the queries
    channels = [str(ch).lower() for ch in rule.target_channels or []] #the datasets contain both "Security" and "security" like i saw in perivous running tests
    eids = rule.target_event_ids or []
    available_channels = {str(ch).lower() for ch in available_channels}
    available_pairs = {(str(ch).lower(), eid) for ch, eid in available_pairs}

    if src == "unknown" or (not channels and not eids):
        return UNKNOWN

    #service rules (any event id of the channel), rules without event ids,
    #or an index where the event id field could not be resolved -> compare only channels
    if src == "service" or not eids or not available_pairs:
        if not channels:
            return UNKNOWN
        return COVERED if any(ch in available_channels for ch in channels) else NO_TELEMETRY

    #detection rule with an event id but without an inferred channel
    if not channels:
        return COVERED if any(eid in available_event_ids for eid in eids) else NO_TELEMETRY

    #detection / logsource rules: exact (channel, event_id) pairs
    for ch in channels:
        for eid in eids:
            if (ch, eid) in available_pairs:
                return COVERED
    return NO_TELEMETRY

#a correlation rule is covered if at least one referenced atomic rule is covered
def classify_correlation(rule: RuleRecord, atomic_status: Dict[str, str]) -> str:
    refs = [str(ref).strip().lower() for ref in (rule.ref_rules or []) if str(ref).strip()]
    statuses = [atomic_status.get(ref) for ref in refs]

    if COVERED in statuses:
        return COVERED
    #no references, unresolved references or unknown referenced rules -> no conclusion
    if not statuses or UNKNOWN in statuses or None in statuses:
        return UNKNOWN
    return NO_TELEMETRY

def _rule_entry(rule: RuleRecord, status: str) -> Dict[str, Any]:
    return {
        "id": rule.id,
        "rule_id": rule.rule_id,
        "title": rule.title,
        "rule_type": rule.rule_type,
        "enabled": rule.enabled,
        "status": status,
        "target_source": rule.target_source,
        "target_channels": rule.target_channels,
        "target_event_ids": rule.target_event_ids,
        "ref_rules": rule.ref_rules,
        "source_path": rule.source_path,
    }

def _print_counts(label: str, entries: List[Dict[str, Any]]) -> None:
    counts = {COVERED: 0, NO_TELEMETRY: 0, UNKNOWN: 0}
    enabled_gaps = 0
    for e in entries:
        counts[e["status"]] += 1
        if e["status"] == NO_TELEMETRY and e["enabled"]:
            enabled_gaps += 1
    print(f"{label:<18}: {counts[COVERED]} covered | {counts[NO_TELEMETRY]} no telemetry "
          f"({enabled_gaps} of them enabled) | {counts[UNKNOWN]} unknown")

def profile_rules(events_index: str = "windows-events", schema: str = "native", db_path: Optional[str | Path] = None,
                  output: Optional[str | Path] = None, show: int = 20, only_enabled: bool = False) -> Optional[Dict[str, Any]]:
    # load opensearch settings and read the telemetry that exists in the events index
    cfg = load_config()
    with OpenSearchConnector(url=cfg.url, index_name=cfg.alerts_index, username=cfg.username,  password=cfg.password, bearer_token=cfg.bearer_token) as os_connector:
        if not os_connector.ping():
            print("error: cannot connect to opensearch. aborting profiling.")
            return None
        available_pairs, available_channels, available_event_ids = fetch_available_telemetry(os_connector, events_index=events_index, schema=schema)

    print(f"discovered {len(available_channels)} channels and {len(available_pairs)} unique (channel, event_id) pairs in '{events_index}'.")
    for ch, eid in sorted(available_pairs):
        print(f"   -> ({ch!r}, {eid})")

    # with an empty index every rule would look like a gap, which says nothing
    if not available_pairs and not available_channels:
        print("warning: index appears empty or fields could not be resolved. no report generated.")
        return None

    # the database is only read
    db = RulesDB(db_path) if db_path else RulesDB()
    all_rules = db.get_all_rules(schema=schema)
    if only_enabled:
        all_rules = [r for r in all_rules if r.enabled]

    atomic_rules = [r for r in all_rules if r.rule_type == "atomic"]
    correlation_rules = [r for r in all_rules if r.rule_type == "correlation"]

    # step 1 -- atomic rules + alias map (rule_id, title, file stem) used by correlation references
    atomic_entries: List[Dict[str, Any]] = []
    atomic_status: Dict[str, str] = {}
    for r in atomic_rules:
        status = classify_atomic(r, available_pairs, available_channels, available_event_ids)
        atomic_entries.append(_rule_entry(r, status))

        for alias in (r.rule_id, r.title, Path(r.source_path).stem if r.source_path else None):
            if alias:
                key = str(alias).strip().lower()
                prev = atomic_status.get(key)
                if prev is None or STATUS_RANK[status] > STATUS_RANK[prev]:
                    atomic_status[key] = status

    # step 2 -- correlation rules inherit the status of the referenced atomic rules
    corr_entries = [_rule_entry(cr, classify_correlation(cr, atomic_status)) for cr in correlation_rules]

    # step 3 -- missing log sources: which channels the rules without telemetry are waiting for
    missing_sources: Dict[str, int] = {}
    for e in atomic_entries:
        if e["status"] == NO_TELEMETRY:
            for ch in e["target_channels"] or ["<no channel>"]:
                missing_sources[ch] = missing_sources.get(ch, 0) + 1

    print("\n======================================================")
    _print_counts("atomic rules", atomic_entries)
    _print_counts("correlation rules", corr_entries)
    print("======================================================")

    if missing_sources:
        print("\nmissing log sources (channel -> rules waiting for it):")
        for ch, n in sorted(missing_sources.items(), key=lambda x: (-x[1], x[0])):
            print(f"   {n:>5}  {ch}")

    gaps = [e for e in atomic_entries + corr_entries if e["status"] == NO_TELEMETRY]
    # enabled rules first, they are the ones that run without data today
    gaps.sort(key=lambda e: (not e["enabled"], e["rule_type"], e["title"]))
    if gaps and show > 0:
        print(f"\nrules without telemetry (first {min(show, len(gaps))} of {len(gaps)}):")
        for e in gaps[:show]:
            print(f"   [{e['rule_type']}] enabled={e['enabled']} | {e['title']} | channels={e['target_channels']} event_ids={e['target_event_ids']}")

    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "events_index": events_index,
        "schema": schema,
        "telemetry": {
            "channels": sorted(available_channels),
            "pairs": [[ch, eid] for ch, eid in sorted(available_pairs)],
        },
        "missing_sources": missing_sources,
        "rules": atomic_entries + corr_entries,
    }

    if output:
        out_path = Path(output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")

    return report

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="read-only report of the rules that have telemetry in opensearch (the database is never modified)")
    parser.add_argument("--events-index", default="windows-events", help="opensearch index with log events (default: windows-events)",)
    parser.add_argument("--schema", choices=["native", "ecs"], default="native", help="field schema to profile (default: native)",)
    parser.add_argument("--db-path", default=None, help="path to sqlite rules database (default: data/rules.db)",)
    parser.add_argument("--output", default=None, help="optional path of a json file with the full report",)
    parser.add_argument("--show", type=int, default=20, help="how many rules without telemetry to print (default: 20)",)
    parser.add_argument("--only-enabled", action="store_true", help="profile only the enabled rules",)
    args = parser.parse_args()
    profile_rules(events_index=args.events_index, schema=args.schema, db_path=args.db_path,
                  output=args.output, show=args.show, only_enabled=args.only_enabled,)
