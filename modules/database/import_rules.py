from pathlib import Path
from typing import Any, Dict, List, Optional
import re
from sigma.correlations import SigmaCorrelationRule, SigmaCorrelationType, SigmaExtendedCorrelationCondition
from modules.parser.rules import load_rules
from modules.parser.correlation_rules import load_correlation_rules
from modules.parser.translator import translate_atomic_rule, translate_correlation_rule
from modules.parser.correlation_plan import PLAN_VERSION, build_event_count_plan, build_temporal_plan, build_value_count_plan
from modules.parser.correlation_plan import correlation_rule_id, reference_names
from modules.database.rules_db import RulesDB, RuleRecord
from modules.parser.logsource_mapping import extract_target_metadata
from modules.parser.rules import LoadedRule

_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}

#converts the sigma timespan (ex 5m) to seconds
def timespan_to_seconds(cr: SigmaCorrelationRule) -> Optional[int]:
    timespan = cr.timespan
    if timespan is None:
        return None

    #pysigma computes the seconds itself
    if timespan.seconds and timespan.seconds > 0:
        return int(timespan.seconds)

    #fallback: read "<number><unit>" by hand, e.g. "5m" -> 5 * 60
    match = re.fullmatch(r"\s*(\d+)\s*([smhdw])\s*", str(timespan.spec))
    if match is None:
        return None
    number = int(match.group(1))
    unit = match.group(2)
    return number * _UNITS[unit]


#every name a sigma rule can be referenced by, normalized (lowercase, no spaces around).
#sigma references normally use the id or the name; the title and the file name are accepted as well.
#note: when one yaml file contains an atomic rule AND the correlation that uses it, both have the same file name;
#ReferenceResolver.lookup() checks the atomic rules first, so that name then means the atomic rule
def rule_names(rule: Any, source_path: str) -> List[str]:
    candidates = [rule.id, rule.name, rule.title]
    if source_path:
        candidates.append(Path(source_path).stem)

    names = []
    for value in candidates:
        if value:
            names.append(str(value).strip().lower())
    return names


def tags_of(rule: Any) -> List[str]:
    tags = []
    for tag in rule.tags:
        tags.append(str(tag))
    return tags


def level_of(rule: Any, default: str) -> str:
    if rule.level:
        return rule.level.name.lower()
    return default


#load_correlation_rules() stores the path of the yaml file on every rule; the fallback is for rules created otherwise
def correlation_source_path(cr: SigmaCorrelationRule) -> str:
    path = getattr(cr, "source_path", None)
    if path:
        return str(path)
    return "correlation/" + cr.title

#atomic rules

#translates every atomic rule. returns 4 values:
#  records        : the RuleRecord rows to store
#  atomic_by_name : every name of an atomic rule -> what a correlation needs to know about it (see ReferenceResolver)
#  skipped        : how many rules could not be translated
#  errors         : the yaml files that could not be loaded
def import_atomic_rules(rules_dir: str, schema: str):
    loaded_rules, errors = load_rules(rules_dir)
    records = []
    atomic_by_name = {}
    skipped = 0

    for loaded in loaded_rules:
        rule = loaded.rule
        meta = extract_target_metadata(rule)
        body = translate_atomic_rule(rule, timeframe="all", schema=schema)
        if body is None:
            skipped += 1
            continue
        lucene = body["query"]["bool"]["filter"][0]["query_string"]["query"]

        if rule.id:
            rule_id = str(rule.id)
        elif rule.name:
            rule_id = rule.name
        else:
            rule_id = Path(loaded.source_path).stem

        record = RuleRecord(
            title=rule.title,
            query_body=body,
            source_path=str(loaded.source_path),
            rule_type="atomic",
            rule_id=rule_id,
            level=level_of(rule, "unknown"),
            rule_tags=tags_of(rule),
            lucene_query=lucene,
            schema=schema,
            enabled=0,
            logsource_category=meta["logsource_category"],
            logsource_service=meta["logsource_service"],
            target_channels=meta["target_channels"],
            target_event_ids=meta["target_event_ids"],
            target_source=meta["target_source"],
            ref_rules=[],
        )
        records.append(record)

        #the logsource is kept so the group-by fields of a correlation can be mapped per referenced rule (ecs)
        info = {"kind": "atomic", "rule_id": rule_id, "query": lucene, "logsource": rule.logsource}
        for name in rule_names(rule, str(loaded.source_path)):
            atomic_by_name[name] = info

    return records, atomic_by_name, skipped, errors

#correlation rules

#the row of a correlation rule. without a plan, the stored plan is only {"v", "type"} (+ skip_reason): that is enough
#for the scheduler to know the rule exists and why it is not evaluated
def correlation_record(cr: SigmaCorrelationRule, schema: str, body: Optional[Dict[str, Any]] = None, plan: Optional[Dict[str, Any]] = None, skip_reason: Optional[str] = None,
                       refs: Optional[List[str]] = None) -> RuleRecord:
    #an extended condition (and/or/not) has no count
    if isinstance(cr.condition, SigmaExtendedCorrelationCondition):
        count = 1
    else:
        count = int(cr.condition.count)

    if plan:
        #a copy, so adding skip_reason below never changes a plan that is also embedded in another rule
        stored_plan = dict(plan)
    else:
        stored_plan = {"v": PLAN_VERSION, "type": cr.type.name.lower()}
    if skip_reason:
        stored_plan["skip_reason"] = skip_reason

    if body is None:
        body = {}
    if refs is None:
        refs = []

    group_fields = []
    if cr.group_by:
        for group_field in cr.group_by:
            group_fields.append(group_field)

    return RuleRecord(
        title=cr.title,
        query_body=body,
        source_path=correlation_source_path(cr),
        rule_type="correlation",
        rule_id=correlation_rule_id(cr),
        level=level_of(cr, "high"),
        rule_tags=tags_of(cr),
        lucene_query=None,
        group_fields=group_fields,
        threshold_count=count,
        schema=schema,
        enabled=0,
        target_source="correlation",
        ref_rules=refs,
        timespan_seconds=timespan_to_seconds(cr),
        correlation_plan=stored_plan,
    )


def import_value_count_rule(cr: SigmaCorrelationRule, schema: str, atomic_by_name: Dict[str, Any], correlation_index_by_name: Dict[str, int]) -> RuleRecord:
    refs = reference_names(cr)
    if isinstance(cr.condition, SigmaExtendedCorrelationCondition):
        return correlation_record(cr, schema, skip_reason="extended correlation conditions (and/or/not) are not supported yet", refs=refs)

    ref_queries = []
    ref_logsource = None
    unresolved = []
    correlation_refs = []
    seen_refs = set()

    for name in refs:
        key = name.strip().lower()
        if not key or key in seen_refs:
            continue
        seen_refs.add(key)

        found = atomic_by_name.get(key)
        if found is None:
            if key in correlation_index_by_name:
                correlation_refs.append(name)
            else:
                unresolved.append(name)
            continue

        if found["query"] not in ref_queries:
            ref_queries.append(found["query"])
        if ref_logsource is None:
            ref_logsource = found["logsource"]

    if correlation_refs:
        reason = "value_count references correlation rules, but only atomic references are supported: " + ", ".join(correlation_refs)
        return correlation_record(cr, schema, skip_reason=reason, refs=refs)

    if unresolved:
        reason = "unresolved reference(s): " + ", ".join(unresolved)
        return correlation_record(cr, schema, skip_reason=reason, refs=refs)

    if not ref_queries:
        return correlation_record(cr, schema, skip_reason="value_count has no referenced atomic rules", refs=refs)

    if len(ref_queries) == 1:
        ref_query = ref_queries[0]
    else:
        ref_query = " OR ".join("(" + query + ")" for query in ref_queries)

    try:
        plan = build_value_count_plan(cr, query=ref_query, schema=schema, logsource=ref_logsource, lookback=timespan_to_seconds(cr) or 0)
    except Exception as error:
        return correlation_record(cr, schema, skip_reason=f"value_count import error: {error}", refs=refs)

    #query_body is intentionally empty: the scheduler builds the request from the plan (composite + cardinality),
    #so nobody can run a stored body that counts documents instead of distinct values
    record = correlation_record(cr, schema, body={}, plan=plan, refs=refs)
    record.lucene_query = ref_query
    return record

#step 2 -- one event_count rule. it is translated exactly as before (its query_body is what the scheduler runs) and it
#also gets a plan (used when a temporal rule depends on it).
#correlation_index_by_name is only used to recognise a reference to another correlation
def import_event_count_rule(cr: SigmaCorrelationRule, schema: str, atomic_by_name: Dict[str, Any], correlation_index_by_name: Dict[str, int]) -> RuleRecord:
    ref_rules = [] # the referenced names as written in the yaml (stored in the ref_rules column)
    ref_queries = [] # the lucene queries of the referenced atomic rules that were found
    ref_logsource = None # logsource of the first referenced rule found (maps the group-by fields, as before)
    unresolved = [] # names that match no rule
    correlation_refs = [] # names of other correlation rules

    for name in reference_names(cr):
        if name == "":
            continue
        if name not in ref_rules:
            ref_rules.append(name)

        key = name.lower()
        if key not in atomic_by_name:
            if key in correlation_index_by_name:
                correlation_refs.append(name)
            else:
                unresolved.append(name)
            continue

        found = atomic_by_name[key]
        if found["query"] not in ref_queries:
            ref_queries.append(found["query"])
        if ref_logsource is None:
            ref_logsource = found["logsource"]

    #an event_count over another correlation would have to count the matches of that correlation, not events
    if len(correlation_refs) > 0:
        reason = "event_count over a correlation rule is not supported yet: " + ", ".join(correlation_refs)
        return correlation_record(cr, schema, skip_reason=reason, refs=ref_rules)

    #without any resolved query the aggregation would have no filter and would count EVERY event of the window
    if len(ref_queries) == 0:
        if len(unresolved) > 0:
            reason = "no referenced rule could be resolved: " + ", ".join(unresolved)
        else:
            reason = "no referenced rule could be resolved: (no rules listed)"
        return correlation_record(cr, schema, skip_reason=reason, refs=ref_rules)

    if len(unresolved) > 0:
        print(f"warning: {cr.title}: unresolved references {unresolved}, only the resolved rules are counted")

    #several referenced queries are combined with OR: event_count counts the events of all of them together
    if len(ref_queries) == 1:
        ref_query = ref_queries[0]
    else:
        parts = []
        for query in ref_queries:
            parts.append("(" + query + ")")
        ref_query = " OR ".join(parts)

    try:
        body = translate_correlation_rule(cr, ref_query=ref_query, timeframe="all", schema=schema, ref_logsource=ref_logsource)
        plan = build_event_count_plan(cr, body, cr.group_by or [], timespan_to_seconds(cr) or 0)
    except Exception as error:
        return correlation_record(cr, schema, skip_reason=f"event_count import error: {error}", refs=ref_rules)

    record = correlation_record(cr, schema, body=body, plan=plan, refs=ref_rules)
    record.lucene_query = ref_query
    return record


#step 3 -- a correlation type this engine cannot evaluate yet
def unsupported_rule_record(cr: SigmaCorrelationRule, schema: str) -> RuleRecord:
    if isinstance(cr.condition, SigmaExtendedCorrelationCondition):
        reason = "extended correlation conditions (and/or/not) are not supported yet"
    else:
        reason = "unsupported correlation type: " + cr.type.name.lower()
    return correlation_record(cr, schema, skip_reason=reason, refs=reference_names(cr))


#answers the question "which rule is meant by this name?" for the temporal rules
#it is a class only to keep together the dictionaries it needs
class ReferenceResolver:
    def __init__(self, atomic_by_name: Dict[str, Any], corr_rules: List[SigmaCorrelationRule], correlation_index_by_name: Dict[str, int], corr_records: Dict[int, RuleRecord]):
        self.atomic_by_name = atomic_by_name
        self.corr_rules = corr_rules
        self.correlation_index_by_name = correlation_index_by_name
        #position in corr_rules -> RuleRecord; it is filled while the correlations are imported
        self.corr_records = corr_records

    def lookup(self, name: str) -> Optional[Dict[str, Any]]:
        key = name.strip().lower()

        #atomic rules first (see rule_names)
        if key in self.atomic_by_name:
            return self.atomic_by_name[key]

        if key not in self.correlation_index_by_name:
            return None

        position = self.correlation_index_by_name[key]
        child = self.corr_rules[position]
        answer = {
            "kind": "correlation",
            #the same id as the row and the plan of that rule, so duplicates and cycles are recognised
            "rule_id": correlation_rule_id(child),
            "sigma_rule": child,
            "plan": None,
        }

        #a child imported already: give its plan, or its skip reason (then the parent is skipped too, with the reason)
        if position in self.corr_records:
            child_plan = self.corr_records[position].correlation_plan
            if child_plan.get("skip_reason"):
                answer["skip_reason"] = child_plan["skip_reason"]
            else:
                answer["plan"] = child_plan
        return answer


#step 4 -- one temporal rule
def import_temporal_rule(cr: SigmaCorrelationRule, schema: str, resolver: ReferenceResolver) -> RuleRecord:
    refs = reference_names(cr)
    try:
        plan = build_temporal_plan(cr, resolver, schema)
    except ValueError as error:
        #a problem of the rule (unresolved reference, cycle, ...): the message becomes the skip reason
        return correlation_record(cr, schema, skip_reason=str(error), refs=refs)
    except Exception as error:
        #an unexpected error (a bug, not a rule problem) still must not stop the import of the other rules
        return correlation_record(cr, schema, skip_reason="temporal import error: " + repr(error), refs=refs)
    return correlation_record(cr, schema, plan=plan, refs=refs)

#the whole import

def import_rules(rules_dir: str, schema: str = "native", db_path: Optional[str | Path] = None) -> int:
    if db_path:
        db = RulesDB(db_path)
    else:
        db = RulesDB()

    # step 1 -- atomic rules
    records, atomic_by_name, skipped_atomic, errors = import_atomic_rules(rules_dir, schema)

    corr_rules = load_correlation_rules(Path(rules_dir) / "correlation")

    #every name of a correlation rule -> its position in the list corr_rules
    correlation_index_by_name = {}
    for position in range(len(corr_rules)):
        cr = corr_rules[position]
        for name in rule_names(cr, correlation_source_path(cr)):
            correlation_index_by_name[name] = position

    #position in corr_rules -> RuleRecord of that correlation
    corr_records = {}

    # steps 2 and 3 -- event_count/value_count rules and the types that are not supported yet
    for position in range(len(corr_rules)):
        cr = corr_rules[position]
        if cr.type == SigmaCorrelationType.TEMPORAL:
            continue
        if cr.type == SigmaCorrelationType.EVENT_COUNT:
            corr_records[position] = import_event_count_rule(cr, schema, atomic_by_name, correlation_index_by_name)
        elif cr.type == SigmaCorrelationType.VALUE_COUNT:
            corr_records[position] = import_value_count_rule(cr, schema, atomic_by_name, correlation_index_by_name)
        else:
            corr_records[position] = unsupported_rule_record(cr, schema)

    # step 4 -- temporal rules (they can use the event_count plans of step 2)
    resolver = ReferenceResolver(atomic_by_name, corr_rules, correlation_index_by_name, corr_records)
    for position in range(len(corr_rules)):
        cr = corr_rules[position]
        if cr.type == SigmaCorrelationType.TEMPORAL:
            corr_records[position] = import_temporal_rule(cr, schema, resolver)

    #the correlations are written after the atomic rules, in the order of their files
    for position in range(len(corr_rules)):
        records.append(corr_records[position])
    count = db.upsert_rules(records, preserve_enabled=True)

    #summary: how many correlations were skipped, and why
    skipped_reasons = {}
    for position in corr_records:
        reason = corr_records[position].correlation_plan.get("skip_reason")
        if reason:
            if reason not in skipped_reasons:
                skipped_reasons[reason] = 0
            skipped_reasons[reason] += 1
    corr_skipped = 0
    for reason in skipped_reasons:
        corr_skipped += skipped_reasons[reason]

    print(f"imported: {count} (correlation: {len(corr_records)}, correlation skipped: {corr_skipped}) | atomic skipped: {skipped_atomic} | load errors: {len(errors)}")
    for reason in sorted(skipped_reasons):
        print(f"  skipped {skipped_reasons[reason]}: {reason}")
    return count


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 2:
        import_rules(sys.argv[1], schema=sys.argv[2])
    else:
        import_rules(sys.argv[1], schema="native")
    print(RulesDB().get_stats())
