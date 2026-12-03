#builds the execution plans of sigma correlation rules
#
#theory
#------
#an atomic sigma rule describes ONE event ("a 4625 failed logon"). a correlation rule describes a relation between
#the matches of other rules, counted per group (group-by) inside a time window (timespan):
#  event_count      : the referenced rules matched at least N times for the same group  (5 failed logons, one user)
#  value_count      : the matches contain at least N distinct values of a field         (one user, 10 different hosts)
#  temporal         : at least N DIFFERENT referenced rules matched for the same group  (failed logons AND a success)
#  temporal_ordered : like temporal, but the rules must match in the listed order
#
#a plan is the "compiled" form of a correlation: it is computed once, at import, and stored as json in rules.db
#(column correlation_plan). it holds everything the scheduler needs, so nothing has to be looked up at run time:
#  - the lucene query of every referenced atomic rule
#  - the group-by fields already translated to field names of the events index (separately for every referenced rule)
#  - the condition (op + count) and the timespan
#  - for a referenced correlation (chaining): the plan of that correlation, embedded (nested) in the parent plan
#because a plan is self-contained, a parent can be evaluated even when its child rule is disabled (enabled = 0):
#the child is then only a dependency and produces no alerts of its own.
#
#example: "bf_then_success" = (5 failed logons in 5m) + (1 successful logon), same user and host, within 10m
#  {"v": 1, "type": "temporal", "rule_id": "bf_then_success", "group_by": ["user", "Hostname"], "lookback": 600,
#   "condition": {"op": "gte", "count": 2}, "generate": false,
#   "refs": [
#     {"kind": "correlation", "rule_id": "many_failed", "project": [0, 1], "plan": {...event_count plan...}},
#     {"kind": "atomic", "rule_id": "success_logon", "query": "EventID:4624 AND ...",
#      "fields": ["SubjectUserName.keyword", "Hostname.keyword"], "source_fields": ["SubjectUserName", "Hostname"]}]}
#
#how the other code uses this file
#---------------------------------
#import_rules.py calls build_event_count_plan() and build_temporal_plan(). when a rule cannot be turned into a plan,
#these functions "raise" a ValueError with a message: the function stops there, and import_rules.py catches the error
#and stores the message as plan["skip_reason"] (the rule is kept in the db but never evaluated).
#
#build_temporal_plan() needs to find the rules a correlation refers to by name. it receives a "resolver" object for
#that (class ReferenceResolver in import_rules.py). resolver.lookup(name) returns None when the name is unknown,
#otherwise a dictionary that describes the rule:
#  {"kind": "atomic", "rule_id": ..., "query": ..., "logsource": ...}
#  {"kind": "correlation", "rule_id": ..., "sigma_rule": ..., "plan": ... (event_count only),
#   "skip_reason": ... (only when that rule was skipped)}
from typing import Any, Dict, List

from sigma.correlations import SigmaCorrelationRule, SigmaCorrelationType, SigmaExtendedCorrelationCondition

from modules.parser.translator import map_field

#format version of the stored plans: raise it when the format changes, so older plans in rules.db can be recognised
PLAN_VERSION = 1

#maximum nesting of correlations (parent -> child -> grandchild -> ...). every level adds queries per window
MAX_CORRELATION_DEPTH = 4

#why most fields get ".keyword" (opensearch dynamic mapping, used when events are ingested without a template):
#  a json string becomes a "text" field: it is analyzed (split into lowercase words) for full text search and has no
#  doc values (the per-document column store that aggregations read), so it cannot be aggregated. opensearch adds a
#  "<field>.keyword" subfield with the exact, unanalyzed value (doc values, aggregatable, up to 256 characters).
#  a json number becomes a "long" field: aggregatable as it is, and it has NO ".keyword" subfield.
#in the windows-events index only EventID is numeric (checked with GET windows-events/_mapping); ProcessId and the
#other ids are strings there and do need ".keyword". the exact solution is to read the index mapping at run time
NUMERIC_FIELDS = ["eventid"]


class CorrelationCycleError(ValueError):
    #a special kind of ValueError, raised only for a cycle (A -> B -> A).
    #having its own name lets the code below recognise it and pass its message on unchanged
    pass

#names are compared without upper/lower case and without spaces around them: "  Failed_Logon " -> "failed_logon"
def normalize(value: Any) -> str:
    text = str(value)
    text = text.strip().lower()
    return text


#the id under which a correlation rule is stored: its sigma id, or its title when it has no id
#(the same value as the rule_id column of rules.db)
def correlation_rule_id(rule: SigmaCorrelationRule) -> str:
    if rule.id:
        return str(rule.id)
    return rule.title


#the names written under "rules:" in the yaml of a correlation, as plain strings
def reference_names(rule: SigmaCorrelationRule) -> List[str]:
    names = []
    #a rule with an extended condition (and/or/not) has no "rules:" list: pysigma sets rules to None
    if rule.rules is None:
        return names
    for rule_reference in rule.rules:
        name = str(rule_reference.reference)
        names.append(name.strip())
    return names


#true when "matched <op> count" holds. example: condition_is_met("gte", 2, 2) -> True, because 2 >= 2
#gte = greater than or equal, gt = greater than, lte = less than or equal, lt = less than, eq = equal, neq = not equal
#(used at import to check a condition, and later at run time to evaluate it)
def condition_is_met(op: str, matched: int, count: int) -> bool:
    if op == "gte":
        return matched >= count
    if op == "gt":
        return matched > count
    if op == "lte":
        return matched <= count
    if op == "lt":
        return matched < count
    if op == "eq":
        return matched == count
    if op == "neq":
        return matched != count
    raise ValueError(f"unknown condition operator: {op}")


#a short text that identifies a referenced rule, e.g. "atomic:failed_logon".
#a rule can be referenced by its id, its name, its title or its file name; all of them are resolved to the same rule,
#so they give the same key. this is how the same rule written twice is counted only once
def rule_key(found: Dict[str, Any]) -> str:
    return found["kind"] + ":" + normalize(found["rule_id"])


#--------------------------------------------------------------------------------------------------------------------
#group-by fields
#--------------------------------------------------------------------------------------------------------------------

#name of a field as used in an aggregation (see NUMERIC_FIELDS)
def aggregation_field(field_name: str) -> str:
    if field_name.endswith(".keyword"):
        return field_name
    if normalize(field_name) in NUMERIC_FIELDS:
        return field_name
    return field_name + ".keyword"


#sigma group-by names -> field names of the events index -> names used in the aggregation.
#native schema: the name stays the same.
#ecs schema: the name goes through the same processing pipeline as the queries, with the logsource of the rule the
#field belongs to (example: Image becomes process.executable for process_creation rules)
def mapped_group_fields(fields: List[str], schema: str, logsource: Any) -> List[str]:
    result = []
    for field_name in fields:
        index_field = map_field(field_name, schema=schema, logsource=logsource)
        result.append(aggregation_field(index_field))
    return result


#aliases solve "the same information has a different field name in each referenced rule":
#  group-by: [user]
#  aliases:
#    user:
#      many_failed: TargetUserName     <- in the events of rule many_failed the user is in TargetUserName
#      success_logon: SubjectUserName  <- in the events of rule success_logon it is in SubjectUserName
#returns {alias -> field name} for ONE referenced rule (the one whose rule_key() is ref_key).
#the rule names written in the alias mapping are resolved like the references, so an alias that uses the id of a rule
#still matches when "rules:" uses its name
def aliases_for_reference(rule: SigmaCorrelationRule, ref_key: str, resolver: Any) -> Dict[str, str]:
    result = {}
    #rule.aliases.aliases is a dictionary: alias name -> definition of that alias
    all_aliases = rule.aliases.aliases
    for alias_name in all_aliases:
        alias = all_aliases[alias_name]
        #alias.mapping is a dictionary: reference to a rule -> field name in the events of that rule
        for rule_reference in alias.mapping:
            field_name = alias.mapping[rule_reference]
            found = resolver.lookup(str(rule_reference.reference))
            if found is None:
                continue
            if rule_key(found) == ref_key:
                result[str(alias_name)] = str(field_name)
    return result


#for every group-by field of the correlation: the field that holds that value in the events of ONE referenced rule
#(the alias for that rule if there is one, otherwise the group-by name itself)
def source_fields_for_reference(rule: SigmaCorrelationRule, group_by: List[str], ref_key: str, resolver: Any) -> List[str]:
    alias_map = aliases_for_reference(rule, ref_key, resolver)
    source_fields = []
    for group_field in group_by:
        if group_field in alias_map:
            source_fields.append(alias_map[group_field])
        else:
            source_fields.append(group_field)
    return source_fields


#chaining: a child correlation produces groups keyed by ITS OWN group-by fields, e.g. [TargetUserName, Hostname].
#the parent groups by its own fields, so every parent field (after the alias for this child) must be one of the
#child's fields. the result keeps, in the parent's order, the position of each of those fields in the child's key
#(a "projection", as in relational algebra):
#  child group-by [TargetUserName, Hostname], parent group-by [Hostname] -> projection [1]
#  child key ("admin", "DC01") -> parent key ("DC01",)
def projection_to_parent(parent_fields: List[str], child_group_by: List[str], child_name: str) -> List[int]:
    child_fields = []
    for child_field in child_group_by:
        child_fields.append(str(child_field))

    projection = []
    for parent_field in parent_fields:
        if parent_field not in child_fields:
            raise ValueError(f"group-by incompatible for dependency {child_name}: {parent_field!r} is not in child group-by {child_fields}")
        position = child_fields.index(parent_field)
        projection.append(position)
    return projection


#--------------------------------------------------------------------------------------------------------------------
#condition
#--------------------------------------------------------------------------------------------------------------------

#condition of a correlation as {"op": ..., "count": ...}. a temporal rule written without a condition already gets
#"gte <number of rules>" from pysigma while parsing (= all referenced rules must match)
def condition_of(rule: SigmaCorrelationRule) -> Dict[str, Any]:
    cond = rule.condition
    if isinstance(cond, SigmaExtendedCorrelationCondition):
        raise ValueError("extended correlation conditions (and/or/not) are not supported yet")
    op = cond.op.name.lower()
    count = int(cond.count)
    return {"op": op, "count": count}


#a group only appears when at least one referenced rule matched for it, so the number of distinct matched rules is
#always between 1 and n. a condition that no value from 1 to n satisfies (e.g. "gte 3" with 2 rules left after
#duplicate references were removed) would silently never fire: it becomes a skip reason instead
def check_condition_can_be_met(cond: Dict[str, Any], number_of_refs: int) -> None:
    for matched in range(1, number_of_refs + 1):
        if condition_is_met(cond["op"], matched, cond["count"]):
            return
    raise ValueError(f"condition {cond['op']} {cond['count']} can never be met with {number_of_refs} distinct referenced rules")


#--------------------------------------------------------------------------------------------------------------------
#plans
#--------------------------------------------------------------------------------------------------------------------

#the part of a temporal plan that describes one referenced ATOMIC rule
def atomic_reference(found: Dict[str, Any], source_fields: List[str], schema: str) -> Dict[str, Any]:
    #the fields are mapped with the logsource of THIS referenced rule: two referenced rules can come from different logs
    fields = mapped_group_fields(source_fields, schema, found["logsource"])
    return {
        "kind": "atomic",
        "rule_id": found["rule_id"],
        "query": found["query"],
        "fields": fields,
        "source_fields": source_fields,
    }


#the part of a temporal plan that describes one referenced CORRELATION rule (chaining).
#child_stack = the rules being compiled at this moment, including the parent (used to detect cycles)
def correlation_reference(found: Dict[str, Any], child_name: str, source_fields: List[str], resolver: Any,
                          schema: str, depth: int, child_stack: List[str]) -> Dict[str, Any]:
    child_rule = found["sigma_rule"]

    if child_rule.type == SigmaCorrelationType.TEMPORAL:
        #a temporal child is compiled now (recursion: build_temporal_plan calls itself, one level deeper)
        try:
            child_plan = build_temporal_plan(child_rule, resolver, schema, depth + 1, child_stack)
        except CorrelationCycleError:
            #a cycle message already shows the whole path: pass it on unchanged
            raise
        except ValueError as error:
            raise ValueError(f"depends on {child_name}: {error}")

    elif child_rule.type == SigmaCorrelationType.EVENT_COUNT:
        #an event_count child was already compiled by import_rules.py (before the temporal rules)
        child_plan = found["plan"]
        if not child_plan:
            raise ValueError(f"event_count dependency has no executable plan: {child_name}")

    else:
        raise ValueError(f"unsupported correlation dependency type {child_rule.type.name.lower()}: {child_name}")

    projection = projection_to_parent(source_fields, child_plan["group_by"], child_name)
    return {
        "kind": "correlation",
        "rule_id": found["rule_id"],
        "project": projection,
        "plan": child_plan,
    }


#compiles a temporal correlation into a plan (see the theory at the top of the file).
#
#dependency order: the references are resolved depth-first. a referenced temporal correlation is compiled (by calling
#this same function again) before the parent that embeds it; a referenced event_count reuses the plan import_rules.py
#built for it before. compiling children before parents is exactly the topological order of the dependency graph.
#
#cycles: "stack" is the list of the rules being compiled at this moment, from the outermost parent down to this rule.
#meeting a rule that is already in that list means the references came back to it (A -> B -> A): the plan would be
#infinite, so the rule is refused.
def build_temporal_plan(rule: SigmaCorrelationRule, resolver: Any, schema: str, depth: int = 1, stack: List[str] = None) -> Dict[str, Any]:
    if stack is None:
        stack = []
    rule_id = correlation_rule_id(rule)

    #1. checks on the rule itself
    if rule_id in stack:
        path = stack + [rule_id]
        raise CorrelationCycleError("correlation cycle: " + " -> ".join(path))
    if depth > MAX_CORRELATION_DEPTH:
        raise ValueError(f"correlation chain exceeds maximum depth {MAX_CORRELATION_DEPTH}")
    if rule.type != SigmaCorrelationType.TEMPORAL:
        raise ValueError(f"correlation type {rule.type.name.lower()} cannot be evaluated as a temporal dependency")

    #read before the references: a rule with an extended condition has no "rules:" list, so it would otherwise be
    #reported with a misleading "no referenced rules"
    cond = condition_of(rule)

    #no group-by = one single group for all events
    group_by = []
    if rule.group_by:
        for group_field in rule.group_by:
            group_by.append(str(group_field))

    #2. one entry per referenced rule
    refs = []
    used_keys = []
    for name in reference_names(rule):
        found = resolver.lookup(name)
        if found is None:
            raise ValueError(f"unresolved reference: {name}")

        #the same rule referenced twice (by id and by name) counts once: temporal counts DISTINCT rules
        key = rule_key(found)
        if key in used_keys:
            continue
        used_keys.append(key)

        if found.get("skip_reason"):
            raise ValueError(f"depends on skipped rule {name}: {found['skip_reason']}")

        source_fields = source_fields_for_reference(rule, group_by, key, resolver)

        if found["kind"] == "atomic":
            refs.append(atomic_reference(found, source_fields, schema))
        else:
            child_stack = stack + [rule_id]
            refs.append(correlation_reference(found, name, source_fields, resolver, schema, depth, child_stack))

    #3. checks on the whole rule
    if len(refs) == 0:
        raise ValueError("temporal correlation has no referenced rules")
    check_condition_can_be_met(cond, len(refs))

    #seconds; at run time the window is max(timespan, scheduler interval), like for event_count
    lookback = 0
    if rule.timespan is not None and rule.timespan.seconds:
        lookback = int(rule.timespan.seconds)

    return {
        "v": PLAN_VERSION,
        "type": "temporal",
        "rule_id": rule_id,
        "group_by": group_by,
        "lookback": lookback,
        "condition": cond,
        #informational only: in this engine an individual rule alerts when enabled = 1 (admin decision), not by generate
        "generate": bool(rule.generate),
        "refs": refs,
    }


#plan of an event_count correlation. it is taken from the query_body that translate_correlation_rule produced for the
#standalone rule, copying the query and the aggregation fields exactly: used as a dependency of a temporal rule, it
#must group and count the same events as when it runs on its own.
#shape of query_body: {"size": 0, "query": {"bool": {"filter": [{"query_string": {...}}]}},
#                      "aggs": {"correlation_buckets": {"terms": ...} or {"multi_terms": ...} or {"value_count": ...}}}
def build_event_count_plan(rule: SigmaCorrelationRule, query_body: Dict[str, Any], group_fields: List[str], lookback: int) -> Dict[str, Any]:
    #the lucene query is in the query_string filter
    query = None
    filters = query_body["query"]["bool"]["filter"]
    for one_filter in filters:
        if "query_string" in one_filter:
            query = one_filter["query_string"]["query"]
            break
    if not query:
        #without a query the aggregation would count EVERY event of the window
        raise ValueError("event_count has no query: none of its referenced rules was resolved")

    #the aggregation fields: one field (terms), several fields (multi_terms), or none (no group-by: value_count on _id)
    fields = []
    aggregation = query_body["aggs"]["correlation_buckets"]
    if "terms" in aggregation:
        fields.append(aggregation["terms"]["field"])
    elif "multi_terms" in aggregation:
        for term in aggregation["multi_terms"]["terms"]:
            fields.append(term["field"])

    group_by = []
    for group_field in group_fields:
        group_by.append(group_field)

    return {
        "v": PLAN_VERSION,
        "type": "event_count",
        "rule_id": correlation_rule_id(rule),
        "group_by": group_by,
        "fields": fields,
        "query": query,
        "lookback": int(lookback),
        "condition": condition_of(rule),
    }
