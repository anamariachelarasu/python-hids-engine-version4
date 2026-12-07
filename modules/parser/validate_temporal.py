#validation of the temporal correlations (stages 3, 4 and 5) on a dataset whose answer is known in advance.
#
#how do we know that the code works? three checks, each one catches a different kind of mistake:
#
#  1. hand-written expectations  (data/validation/temporal/expected.json)
#     for chosen windows we wrote down, by hand, which alerts must appear and with which values. the scenarios sit on
#     the edges of the definitions (an event exactly at the end of the window, a child that fired exactly at E - L,
#     4 failed logons instead of 5, ...): this is where an "off by one" mistake shows up.
#     they also check the plan made by the import (aliases, projection), which the reference below reuses
#
#  2. the reference evaluator  (the "sweep")
#     a second, much simpler implementation of the same definitions: it applies them literally, tick by tick, on the
#     events in python. no histogram, no composite aggregation, no pages. it is slow but easy to read and to trust.
#     for EVERY tick of the day, every temporal rule and several scheduler settings (--interval 60 / 90 / 420, ticks
#     on whole minutes or not), temporal.py and the reference must find the same groups.
#     they share no code for the time windows and the chaining, so the same mistake in both is unlikely
#
#  3. the scheduler  (stage 5)
#     checks 1 and 2 call temporal.py directly. check 3 calls main.run_window, the function the scheduler of main.py
#     calls for every window, for every 60 s window of the day, with ALL the rules of the dataset (atomic, event_count,
#     temporal and a value_count rule that must be skipped). an attack makes its rule fire on many windows in a row,
#     so this checks what only the scheduler does: the split of the rules by type, the cooldown (each attack delivered
#     once), the skipped rule printed once, the delivery of the alerts. the stream of alerts of the whole day is
#     compared with the list written by hand in expected.json AND with the reference evaluator + the same cooldown
#
#  (validate_temporal_mutations.py checks the checks: it puts typical bugs into a copy of temporal.py or main.py and
#   verifies that this validation fails for every one of them)
#
#the search engine
#  offline (the default): the requests of temporal.py and main.py are answered by MemorySearch, a small search engine
#  written below, which imitates opensearch for exactly the requests they send. it needs nothing running.
#  --opensearch: the same events are loaded into a dedicated index of the real opensearch (url from config.json)
#  and the same checks run against it; the alerts of check 3 go to a dedicated alerts index. only this proves that
#  the REQUESTS are right (query_string, range, composite with terms + date_histogram + offset, after_key pages,
#  min/max, multi_terms, _bulk with fixed _id): MemorySearch only imitates them
#
#usage (from the project folder):
#  python modules/parser/validate_temporal.py                               offline
#  python modules/parser/validate_temporal.py --opensearch                  real opensearch
#  python modules/parser/validate_temporal.py --opensearch --keep-index     the indices are kept (to look at them in dashboards)
#  python modules/parser/validate_temporal.py --no-sweep                    without check 2
#  python modules/parser/validate_temporal.py --no-scheduler                without check 3
#  python modules/parser/validate_temporal.py --page-size 1                 one group per page: exercises after_key
#the exit code is 0 when everything passed and 1 otherwise

import argparse
import contextlib
import io
import json
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

#the project folder (two levels above this file), so "modules..." can be imported however the script is started
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from modules.database.import_rules import import_rules
from modules.database.rules_db import RulesDB, RuleRecord
from modules.opensearch.opensearch import FlushResult
from modules.parser import main as engine
from modules.parser import temporal
from modules.parser.events import read_events

DATASET_DIR = PROJECT_ROOT / "data" / "validation" / "temporal"

#the opensearch indices used by --opensearch. they belong to this script only: they are deleted and created again on
#every run, so they must never be the index of real events (windows-events) or of alerts (hids-alerts)
VALIDATION_INDEX = "hids-validation-temporal"
VALIDATION_ALERTS_INDEX = "hids-validation-alerts"

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


#--------------------------------------------------------------------------------------------------------------------
#time
#--------------------------------------------------------------------------------------------------------------------

#"2026-03-02T08:01:00.000Z" -> datetime(2026, 3, 2, 8, 1, tzinfo=utc)
def parse_time(text: str) -> datetime:
    value = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return value.astimezone(timezone.utc)


#milliseconds since 1970-01-01, the unit opensearch uses for dates in aggregations
def to_ms(moment: datetime) -> int:
    return (moment - EPOCH) // timedelta(milliseconds=1)


#for the messages: "08:05" for a whole minute, "20:14:17.250" otherwise
def short_time(moment: datetime) -> str:
    if moment.second == 0 and moment.microsecond == 0:
        return moment.strftime("%H:%M")
    return moment.strftime("%H:%M:%S.%f")[:-3]


#"60s" -> 60000, "123ms" -> 123 (the durations of fixed_interval and offset)
def duration_ms(text: str) -> int:
    if text.endswith("ms"):
        return int(text[:-2])
    if text.endswith("s"):
        return int(text[:-1]) * 1000
    if text.endswith("m"):
        return int(text[:-1]) * 60 * 1000
    if text.endswith("h"):
        return int(text[:-1]) * 60 * 60 * 1000
    if text.endswith("d"):
        return int(text[:-1]) * 24 * 60 * 60 * 1000
    raise ValueError("unknown duration: " + text)


#--------------------------------------------------------------------------------------------------------------------
#fields of an event
#--------------------------------------------------------------------------------------------------------------------

#"TargetUserName.keyword" -> "TargetUserName". in opensearch, a text field has a ".keyword" copy used for exact
#values (aggregations); in an event in memory there is only the field itself
def without_keyword(field: str) -> str:
    if field.endswith(".keyword"):
        return field[:-len(".keyword")]
    return field


#the value of a field in an event, or None when the event does not have it.
#"host.name" is looked up as event["host.name"] first, then as event["host"]["name"]
def event_value(event: Dict[str, Any], field: str) -> Any:
    if field in event:
        return event[field]
    current = event
    for part in field.split("."):
        if not isinstance(current, dict) or part not in current:
            return None
        current = current[part]
    return current


#--------------------------------------------------------------------------------------------------------------------
#query_string: the small part of the lucene syntax used by the rules (needed offline and by the reference)
#--------------------------------------------------------------------------------------------------------------------
#the import turns the "detection" of a rule into a lucene query_string, for example
#    Channel:("Security") AND (EventID:4625)
#to know which events a rule matches without opensearch, this text is read in two steps:
#  1. tokenize_query cuts it into tokens:  field Channel, (, value Security, ), op AND, (, field EventID, value 4625, )
#  2. QueryParser builds a tree from the tokens:
#        {"op": "and", "items": [{"op": "field", "field": "Channel", "values": ["Security"]},
#                                {"op": "field", "field": "EventID", "values": ["4625"]}]}
#  then query_matches(tree, event) answers True/False for one event.
#supported: Field:value  Field:"value"  Field:(v1 OR v2)  AND  OR  NOT  ( )  and two terms side by side (= AND,
#because temporal.py sends default_operator AND). a value matches when it equals the value of the event, ignoring
#upper/lower case. wildcards (* ?), ranges ([a TO b]) and regex (/.../) raise an error: use --opensearch for them.
#difference from opensearch: opensearch splits text fields into words, so "Security" would also match
#"Microsoft-Windows-Security-Auditing". the dataset has no such values, so both give the same answer

SPECIAL_CHARACTERS = "*?[]{}/~^"


def tokenize_query(text: str) -> List[Tuple[str, str]]:
    tokens = []
    position = 0
    while position < len(text):
        char = text[position]

        if char.isspace():
            position += 1
            continue

        if char == "(" or char == ")":
            tokens.append((char, char))
            position += 1
            continue

        if char == '"':
            #a value between quotes: everything up to the closing quote (\" is a quote inside the value)
            value = ""
            position += 1
            while position < len(text) and text[position] != '"':
                if text[position] == "\\" and position + 1 < len(text):
                    position += 1
                value += text[position]
                position += 1
            if position >= len(text):
                raise ValueError("unclosed quote in query: " + text)
            position += 1
            tokens.append(("value", value))
            continue

        #a word, up to a space, a parenthesis or a quote. "EventID:4625" is a field and a value;
        #"Channel:" is a field whose value comes next ("(...)" or "\"...\"")
        word = ""
        field = None
        while position < len(text) and not text[position].isspace() and text[position] not in '()"':
            char = text[position]
            if char == "\\" and position + 1 < len(text):
                #an escaped character is part of the word, whatever it is
                word += text[position + 1]
                position += 2
                continue
            if char == ":" and field is None:
                field = word
                word = ""
                position += 1
                continue
            if char in SPECIAL_CHARACTERS:
                raise ValueError("the offline search does not support '" + char + "' in: " + text + " (use --opensearch)")
            word += char
            position += 1

        if field is not None:
            tokens.append(("field", field))
            if word != "":
                tokens.append(("value", word))
        elif word == "AND" or word == "OR" or word == "NOT":
            tokens.append(("op", word))
        else:
            tokens.append(("value", word))
    return tokens


class QueryParser:
    #reads the tokens from left to right. the grammar, from the weakest operator to the strongest:
    #   or_part   = and_part  ("OR" and_part)*
    #   and_part  = not_part  (["AND"] not_part)*
    #   not_part  = "NOT" not_part  |  primary
    #   primary   = "(" or_part ")"  |  field values
    #   values    = value  |  "(" value ("OR" value)* ")"
    def __init__(self, tokens: List[Tuple[str, str]], text: str):
        self.tokens = tokens
        self.text = text
        self.position = 0

    def peek(self) -> Optional[Tuple[str, str]]:
        if self.position < len(self.tokens):
            return self.tokens[self.position]
        return None

    def take(self) -> Optional[Tuple[str, str]]:
        token = self.peek()
        self.position += 1
        return token

    def error(self, message: str) -> ValueError:
        return ValueError(message + " in query: " + self.text)

    def parse(self) -> Dict[str, Any]:
        tree = self.parse_or()
        if self.peek() is not None:
            raise self.error("unexpected " + str(self.peek()[1]))
        return tree

    def parse_or(self) -> Dict[str, Any]:
        items = [self.parse_and()]
        while self.peek() == ("op", "OR"):
            self.take()
            items.append(self.parse_and())
        if len(items) == 1:
            return items[0]
        return {"op": "or", "items": items}

    def parse_and(self) -> Dict[str, Any]:
        items = [self.parse_not()]
        while True:
            token = self.peek()
            if token == ("op", "AND"):
                self.take()
                items.append(self.parse_not())
            elif token is not None and (token[0] == "field" or token[0] == "(" or token == ("op", "NOT")):
                #two terms side by side: default_operator AND
                items.append(self.parse_not())
            else:
                break
        if len(items) == 1:
            return items[0]
        return {"op": "and", "items": items}

    def parse_not(self) -> Dict[str, Any]:
        if self.peek() == ("op", "NOT"):
            self.take()
            return {"op": "not", "item": self.parse_not()}
        return self.parse_primary()

    def parse_primary(self) -> Dict[str, Any]:
        token = self.take()
        if token is None:
            raise self.error("the query ends too early")
        if token[0] == "(":
            tree = self.parse_or()
            if self.take() != (")", ")"):
                raise self.error("missing )")
            return tree
        if token[0] == "field":
            return {"op": "field", "field": token[1], "values": self.parse_values()}
        raise self.error("a value without a field (" + token[1] + ") is not supported offline")

    def parse_values(self) -> List[str]:
        token = self.take()
        if token is None:
            raise self.error("a field without a value")
        if token[0] == "value":
            return [token[1]]
        if token[0] != "(":
            raise self.error("a field without a value")
        values = []
        while True:
            value = self.take()
            if value is None or value[0] != "value":
                raise self.error("only Field:(v1 OR v2 ...) is supported inside a field group")
            values.append(value[1])
            after = self.take()
            if after == (")", ")"):
                return values
            if after != ("op", "OR"):
                raise self.error("only OR is supported inside a field group")


def parse_query(text: str) -> Dict[str, Any]:
    return QueryParser(tokenize_query(text), text).parse()


#True when the event matches the tree of a query
def query_matches(tree: Dict[str, Any], event: Dict[str, Any]) -> bool:
    if tree["op"] == "and":
        for item in tree["items"]:
            if not query_matches(item, event):
                return False
        return True

    if tree["op"] == "or":
        for item in tree["items"]:
            if query_matches(item, event):
                return True
        return False

    if tree["op"] == "not":
        return not query_matches(tree["item"], event)

    #a field: one of the values must be equal to the value of the event
    value = event_value(event, tree["field"])
    if value is None:
        return False
    text = str(value).lower()
    for expected in tree["values"]:
        if text == expected.lower():
            return True
    return False


#--------------------------------------------------------------------------------------------------------------------
#MemorySearch: answers the requests of temporal.py and main.py like opensearch, from events kept in memory (offline)
#--------------------------------------------------------------------------------------------------------------------
#temporal.py and main.py only call  os_connector.search(index_name, body)  and read the answer, so any object with a
#search method that answers in the same format can stand in for the OpenSearchConnector. the requests it understands:
#  "query": {"bool": {"filter": [{"query_string": ...}, {"range": {"@timestamp": {"gte": ..., "lt": ...}}}]}}
#  "size": N                -> the first N events as hits {"_id", "_source"} (the atomic rules of main.py: 10000)
#  temporal.py, no group-by:  "track_total_hits": true  +  "aggs": {"first_seen": {"min"}, "last_seen": {"max"}}
#  temporal.py, group-by:     "aggs": {"groups": {"composite": {"size", "sources", "after"}, "aggs": {min/max}}}
#                             with "terms" sources (one per group-by field) and, for chaining, a "date_histogram" source
#  main.py, event_count:      "aggs": {"correlation_buckets": {"terms" | "multi_terms" | "value_count"}}

class MemorySearch:
    def __init__(self, events: List[Dict[str, Any]]):
        self.events = events
        #a document id for every event, like the _id opensearch gives a document: "doc-1", "doc-2", ...
        self.ids = []
        for position in range(len(events)):
            self.ids.append("doc-" + str(position + 1))
        self.query_trees = {}  #query text -> its tree (each query is parsed once)
        self.requests = 0

    def tree_of(self, query: str) -> Dict[str, Any]:
        if query not in self.query_trees:
            self.query_trees[query] = parse_query(query)
        return self.query_trees[query]

    def search(self, index_name: str, body: Dict[str, Any]) -> Dict[str, Any]:
        self.requests += 1

        #step 1: the events that pass all the filters of the request
        filters = body["query"]["bool"]["filter"]
        selected = []
        selected_ids = []
        for position in range(len(self.events)):
            event = self.events[position]
            if self.passes_filters(event, filters):
                selected.append(event)
                selected_ids.append(self.ids[position])

        #step 2: the hits, i.e. the first "size" events (10 when the request does not say, like opensearch)
        size = body.get("size", 10)
        hits = []
        for position in range(min(size, len(selected))):
            hits.append({"_id": selected_ids[position], "_source": selected[position]})
        answer = {"hits": {"total": {"value": len(selected), "relation": "eq"}, "hits": hits}}

        #step 3: the aggregation
        aggs = body.get("aggs", {})
        if "groups" in aggs:
            answer["aggregations"] = {"groups": self.composite_groups(selected, aggs["groups"])}
        elif "correlation_buckets" in aggs:
            answer["aggregations"] = {"correlation_buckets": self.correlation_buckets(selected, aggs["correlation_buckets"])}
        else:
            answer["aggregations"] = self.metric_values(selected, aggs)
        return answer

    def passes_filters(self, event: Dict[str, Any], filters: List[Dict[str, Any]]) -> bool:
        for one_filter in filters:
            if "query_string" in one_filter:
                if not query_matches(self.tree_of(one_filter["query_string"]["query"]), event):
                    return False
            elif "range" in one_filter:
                field = list(one_filter["range"])[0]
                bounds = one_filter["range"][field]
                value = event_value(event, field)
                if value is None:
                    return False
                moment = parse_time(value)
                if "gte" in bounds and moment < parse_time(bounds["gte"]):
                    return False
                if "gt" in bounds and moment <= parse_time(bounds["gt"]):
                    return False
                if "lt" in bounds and moment >= parse_time(bounds["lt"]):
                    return False
                if "lte" in bounds and moment > parse_time(bounds["lte"]):
                    return False
            else:
                raise ValueError("MemorySearch does not know the filter " + str(list(one_filter)))
        return True

    #the min / max sub-aggregations (first_seen, last_seen): dates as milliseconds, like opensearch
    def metric_values(self, events: List[Dict[str, Any]], aggs: Dict[str, Any]) -> Dict[str, Any]:
        answer = {}
        for name in aggs:
            spec = aggs[name]
            if "min" in spec:
                kind = "min"
            elif "max" in spec:
                kind = "max"
            else:
                raise ValueError("MemorySearch does not know the aggregation " + str(list(spec)))
            values = []
            for event in events:
                value = event_value(event, spec[kind]["field"])
                if value is not None:
                    values.append(float(to_ms(parse_time(value))))
            if len(values) == 0:
                answer[name] = {"value": None}
            elif kind == "min":
                answer[name] = {"value": min(values)}
            else:
                answer[name] = {"value": max(values)}
        return answer

    #the aggregation of the event_count rules of main.py (built by translator.py):
    #  "terms" (one group-by field), "multi_terms" (several) or "value_count" (no group-by).
    #the buckets with at least min_doc_count events, at most "size" of them, the biggest first (like opensearch)
    def correlation_buckets(self, events: List[Dict[str, Any]], spec: Dict[str, Any]) -> Dict[str, Any]:
        if "value_count" in spec:
            field = spec["value_count"]["field"]
            count = 0
            for event in events:
                if field == "_id" or event_value(event, without_keyword(field)) is not None:
                    count += 1
            return {"value": count}

        if "terms" in spec:
            settings = spec["terms"]
            fields = [settings["field"]]
        elif "multi_terms" in spec:
            settings = spec["multi_terms"]
            fields = []
            for term in settings["terms"]:
                fields.append(term["field"])
        else:
            raise ValueError("MemorySearch does not know the aggregation " + str(list(spec)))

        #{(value of field 1, value of field 2, ...): number of events}
        counts = {}
        for event in events:
            key = []
            for field in fields:
                value = event_value(event, without_keyword(field))
                if value is None:
                    key = None
                    break
                key.append(value)
            if key is None:
                continue
            key = tuple(key)
            if key not in counts:
                counts[key] = 0
            counts[key] += 1

        #the most events first, then by key: (-count, key) sorts exactly like that
        order = []
        for key in counts:
            order.append((-counts[key], key))
        order.sort()

        buckets = []
        for negative_count, key in order:
            if counts[key] < settings.get("min_doc_count", 1):
                continue
            if len(buckets) == settings.get("size", 10):
                break
            if "terms" in spec:
                buckets.append({"key": key[0], "doc_count": counts[key]})
            else:
                texts = []
                for value in key:
                    texts.append(str(value))
                buckets.append({"key": list(key), "key_as_string": "|".join(texts), "doc_count": counts[key]})
        return {"buckets": buckets}

    #the composite aggregation of temporal.py: one page of buckets
    def composite_groups(self, events: List[Dict[str, Any]], groups_agg: Dict[str, Any]) -> Dict[str, Any]:
        composite = groups_agg["composite"]
        sources = composite["sources"]

        #the key of every event: one value per source. an event without a value for a source is in no bucket
        #(this is what opensearch does when "missing_bucket" is not set)
        events_by_key = {}
        for event in events:
            key = []
            for source in sources:
                name = list(source)[0]
                spec = source[name]
                if "terms" in spec:
                    value = event_value(event, without_keyword(spec["terms"]["field"]))
                    if value is None:
                        key = None
                        break
                    key.append(value)
                elif "date_histogram" in spec:
                    histogram = spec["date_histogram"]
                    interval = duration_ms(histogram["fixed_interval"])
                    offset = duration_ms(histogram.get("offset", "0ms"))
                    moment = to_ms(parse_time(event_value(event, histogram["field"])))
                    #the start of the time bucket that contains the event: buckets are [offset + i*interval, ...)
                    key.append(((moment - offset) // interval) * interval + offset)
                else:
                    raise ValueError("MemorySearch does not know the source " + str(list(spec)))
            if key is None:
                continue
            key = tuple(key)
            if key not in events_by_key:
                events_by_key[key] = []
            events_by_key[key].append(event)

        #opensearch returns the buckets sorted by key, one page at a time, starting after the "after" key
        names = []
        for source in sources:
            names.append(list(source)[0])
        keys = sorted(events_by_key)
        if "after" in composite:
            after = []
            for name in names:
                after.append(composite["after"][name])
            after = tuple(after)
            later_keys = []
            for key in keys:
                if key > after:
                    later_keys.append(key)
            keys = later_keys
        page = keys[:composite["size"]]

        buckets = []
        for key in page:
            bucket = {"key": dict(zip(names, key)), "doc_count": len(events_by_key[key])}
            bucket.update(self.metric_values(events_by_key[key], groups_agg.get("aggs", {})))
            buckets.append(bucket)

        answer = {"buckets": buckets}
        #after_key = the key of the last bucket of the page; an empty page has none (= no more pages)
        if len(page) > 0:
            answer["after_key"] = dict(zip(names, page[-1]))
        return answer


#--------------------------------------------------------------------------------------------------------------------
#the reference evaluator: the definitions, applied literally (no histogram, no aggregations)
#--------------------------------------------------------------------------------------------------------------------
#  L(rule) = max(timespan, step)                                  (step = the scheduler window, 60 s)
#  atomic rule A "has" key k at tick E   when A has an event of k with  E - L(parent) <= time < E
#  event_count C fires for k at tick e   when its number of events of k in [e - L(C), e) meets its condition
#  temporal T fires for k at tick E      when the number of its rules that "have" k meets its condition, where a
#                                        referenced correlation R "has" k when R fired, for a key whose projection
#                                        is k, at some tick e with  E - L(T) < e <= E
#the answer of fires() is a set of normalized keys, e.g. {("alice", "ws01")}

def condition_holds(op: str, value: int, count: int) -> bool:
    if op == "gte":
        return value >= count
    if op == "gt":
        return value > count
    if op == "lte":
        return value <= count
    if op == "lt":
        return value < count
    if op == "eq":
        return value == count
    if op == "neq":
        return value != count
    raise ValueError("unknown operator " + op)


class ReferenceEvaluator:
    def __init__(self, events: List[Dict[str, Any]], time_field: str, step_seconds: int):
        self.events = events
        self.time_field = time_field
        self.step_seconds = step_seconds
        self.matching = {}  #query text -> [(time, event)] of the events that match it
        self.memory = {}    #(rule_id, tick) -> keys: every rule is computed once per tick

    def events_of(self, query: str) -> List[Tuple[datetime, Dict[str, Any]]]:
        if query not in self.matching:
            tree = parse_query(query)
            found = []
            for event in self.events:
                if query_matches(tree, event):
                    found.append((parse_time(event[self.time_field]), event))
            self.matching[query] = found
        return self.matching[query]

    #the normalized key of an event for some group-by fields, or None when a field is missing
    def key_of(self, event: Dict[str, Any], fields: List[str]) -> Optional[Tuple[str, ...]]:
        values = []
        for field in fields:
            value = event_value(event, without_keyword(field))
            if value is None:
                return None
            values.append(str(value).strip().lower())
        return tuple(values)

    #{key: number of events} of a query in [start, end)
    def counts(self, query: str, fields: List[str], start: datetime, end: datetime) -> Dict[Tuple[str, ...], int]:
        result = {}
        for moment, event in self.events_of(query):
            if start <= moment and moment < end:
                key = self.key_of(event, fields)
                if key is not None:
                    if key not in result:
                        result[key] = 0
                    result[key] += 1
        return result

    def lookback(self, plan: Dict[str, Any]) -> timedelta:
        return timedelta(seconds=max(plan["lookback"], self.step_seconds))

    def fires(self, plan: Dict[str, Any], tick: datetime) -> Set[Tuple[str, ...]]:
        memory_key = (plan["rule_id"], tick)
        if memory_key in self.memory:
            return self.memory[memory_key]

        lookback = self.lookback(plan)
        op = plan["condition"]["op"]
        count = plan["condition"]["count"]
        result = set()

        if plan["type"] == "event_count":
            counts = self.counts(plan["query"], plan["fields"], tick - lookback, tick)
            for key in counts:
                if condition_holds(op, counts[key], count):
                    result.add(key)

        elif plan["type"] == "temporal":
            rules_with_key = {}  #key -> positions of the referenced rules that have it
            for position in range(len(plan["refs"])):
                for key in self.keys_of_reference(plan["refs"][position], tick, lookback):
                    if key not in rules_with_key:
                        rules_with_key[key] = set()
                    rules_with_key[key].add(position)
            for key in rules_with_key:
                if condition_holds(op, len(rules_with_key[key]), count):
                    result.add(key)

        else:
            raise ValueError("the reference does not know the type " + str(plan["type"]))

        self.memory[memory_key] = result
        return result

    #the keys that one referenced rule "has" for its parent at tick E (parent lookback = lookback)
    def keys_of_reference(self, ref: Dict[str, Any], tick: datetime, lookback: timedelta) -> Set[Tuple[str, ...]]:
        keys = set()
        if ref["kind"] == "atomic":
            for key in self.counts(ref["query"], ref["fields"], tick - lookback, tick):
                keys.add(key)
            return keys

        #a referenced correlation: every tick e = E, E - step, E - 2*step, ... while e > E - L
        step = timedelta(seconds=self.step_seconds)
        child_tick = tick
        while child_tick > tick - lookback:
            for child_key in self.fires(ref["plan"], child_tick):
                projected = []
                for position in ref["project"]:
                    projected.append(child_key[position])
                keys.add(tuple(projected))
            child_tick = child_tick - step
        return keys


#--------------------------------------------------------------------------------------------------------------------
#the dataset
#--------------------------------------------------------------------------------------------------------------------

#imports the rules of the dataset into a temporary database (data/rules.db is not touched) and returns its path.
#the import adds every rule disabled (enabled = 0: the user decides which rules run). here all of them are turned on,
#so that check 3 gets them from get_active_rules, exactly like the scheduler of main.py
def import_dataset() -> Path:
    db_path = Path(tempfile.mkdtemp()) / "validation_rules.db"
    printed = io.StringIO()
    with contextlib.redirect_stdout(printed):
        import_rules(str(DATASET_DIR / "rules"), "native", db_path=db_path)
    print("import: " + printed.getvalue().strip())

    database = RulesDB(db_path)
    for rule in database.get_all_rules():
        database.set_rule_status(title=rule.title, schema="native", enabled=1)
    return db_path


#{short name used in expected.json: RuleRecord}, from the database made by import_dataset
def load_rules(expected: Dict[str, Any], db_path: Path) -> Dict[str, RuleRecord]:
    by_title = {}
    for rule in RulesDB(db_path).get_all_rules():
        by_title[rule.title] = rule

    rules = {}
    for name in expected["rules"]:
        title = expected["rules"][name]
        if title not in by_title:
            raise SystemExit("the rule '" + title + "' of expected.json was not imported")
        rule = by_title[title]
        if rule.correlation_plan.get("skip_reason"):
            raise SystemExit("the rule '" + title + "' was skipped at import: " + rule.correlation_plan["skip_reason"])
        rules[name] = rule
    return rules


def load_events() -> List[Dict[str, Any]]:
    events = []
    for event in read_events(DATASET_DIR / "events.jsonl"):
        events.append(event)
    return events


#--------------------------------------------------------------------------------------------------------------------
#check 1: the hand-written expectations
#--------------------------------------------------------------------------------------------------------------------

#"alice/WS01": a short name of a group, for the messages
def group_label(group_key: Dict[str, Any]) -> str:
    parts = []
    for name in group_key:
        parts.append(str(group_key[name]))
    return "/".join(parts)


#{"user": "Carol", "Hostname": "WS03"} -> (("hostname", "ws03"), ("user", "carol")): equal for the same group,
#however it is written
def comparable_group(group_key: Dict[str, Any]) -> Tuple[Tuple[str, str], ...]:
    pairs = []
    for name in group_key:
        pairs.append((name.lower(), str(group_key[name]).strip().lower()))
    pairs.sort()
    return tuple(pairs)


#the differences between the alerts we expected and the alerts temporal.py produced (empty list = the check passed)
def compare_alerts(expected_alerts: List[Dict[str, Any]], alerts: List[Any]) -> List[str]:
    problems = []

    produced = {}
    for alert in alerts:
        produced[comparable_group(alert.group_key)] = alert
    wanted = {}
    for expected in expected_alerts:
        wanted[comparable_group(expected["group_key"])] = expected

    for group in wanted:
        if group not in produced:
            problems.append("missing alert for " + group_label(wanted[group]["group_key"]))
    for group in produced:
        if group not in wanted:
            problems.append("unexpected alert for " + group_label(produced[group].group_key))

    for group in wanted:
        if group not in produced:
            continue
        expected = wanted[group]
        alert = produced[group]
        label = group_label(expected["group_key"])
        #the exact values (not only the normalized ones): the alert must show the values of the first rule
        if alert.group_key != expected["group_key"]:
            problems.append(label + ": group_key " + json.dumps(alert.group_key) + ", expected " + json.dumps(expected["group_key"]))
        if "event_count" in expected and alert.event_count != expected["event_count"]:
            problems.append(label + ": event_count " + str(alert.event_count) + ", expected " + str(expected["event_count"]))
        if "rules_matched" in expected and alert.summary_data["rules_matched"] != expected["rules_matched"]:
            problems.append(label + ": rules_matched " + str(alert.summary_data["rules_matched"]) + ", expected " + str(expected["rules_matched"]))
        for name in ["first_seen", "last_seen"]:
            if name in expected and alert.summary_data.get(name) != expected[name]:
                problems.append(label + ": " + name + " " + str(alert.summary_data.get(name)) + ", expected " + expected[name])
    return problems


def run_checks(search: Any, index: str, rules: Dict[str, RuleRecord], expected: Dict[str, Any]) -> Tuple[int, int]:
    time_field = expected["time_field"]
    passed = 0
    failed = 0
    print("\n--- check 1: the hand-written expectations (" + str(len(expected["checks"])) + ")")
    for check in expected["checks"]:
        end = parse_time(check["window_end"])
        #the length of the scheduler window (--interval of main.py): the one of the file, unless the check has its own
        step_seconds = expected["step_seconds"]
        if "step_seconds" in check:
            step_seconds = check["step_seconds"]
        #the scheduler window that ends at E; temporal.py widens it to [E - L, E) by itself
        window = (time_field, end - timedelta(seconds=step_seconds), end)
        try:
            alerts = temporal.evaluate_temporal(search, index, rules[check["rule"]], window)
            problems = compare_alerts(check["alerts"], alerts)
        except Exception as error:
            alerts = []
            problems = ["the evaluation raised " + type(error).__name__ + ": " + str(error)]

        labels = []
        for alert in alerts:
            labels.append(group_label(alert.group_key))
        shown = ", ".join(labels) if labels else "no alert"
        step_text = ""
        if step_seconds != expected["step_seconds"]:
            step_text = " (step " + str(step_seconds) + " s)"
        line = check["id"].ljust(6) + " " + check["rule"].ljust(21) + " E=" + short_time(end) + step_text + "  " + shown
        if len(problems) == 0:
            passed += 1
            print("PASS " + line)
        else:
            failed += 1
            print("FAIL " + line)
            print("       why this window: " + check["why"])
            for problem in problems:
                print("       - " + problem)
    return passed, failed


#--------------------------------------------------------------------------------------------------------------------
#check 2: the sweep (temporal.py against the reference, at every tick)
#--------------------------------------------------------------------------------------------------------------------

#one variant = one scheduler setting: windows of step_seconds, the first one ending at "from" + tick_offset_seconds.
#for every rule and every tick, temporal.py and the reference must give the same set of keys
def run_sweep(search: Any, index: str, rules: Dict[str, RuleRecord], expected: Dict[str, Any],
              events: List[Dict[str, Any]]) -> Tuple[int, int]:
    time_field = expected["time_field"]
    sweep = expected["sweep"]
    print("\n--- check 2: the sweep, temporal.py vs the reference evaluator at every tick")

    total_evaluations = 0
    total_differences = 0
    for variant in sweep["variants"]:
        step = timedelta(seconds=variant["step_seconds"])
        offset = timedelta(seconds=variant["tick_offset_seconds"])
        first_tick = parse_time(sweep["from"]) + offset
        last_tick = parse_time(sweep["to"])
        print("step " + str(variant["step_seconds"]) + " s, first tick " + short_time(first_tick) + ": " + variant["why"])

        #a new reference for every variant: L = max(timespan, step) changes with the step
        reference = ReferenceEvaluator(events, time_field, variant["step_seconds"])

        for name in sweep["rules"]:
            rule = rules[name]
            evaluations = 0
            with_alerts = 0
            differences = []
            tick = first_tick
            while tick <= last_tick:
                window = (time_field, tick - step, tick)
                evaluations += 1

                #what the reference says
                wanted = reference.fires(rule.correlation_plan, tick)

                #what temporal.py says, as the same kind of keys (normalized values in the order of the group-by)
                produced = set()
                error = None
                try:
                    for alert in temporal.evaluate_temporal(search, index, rule, window):
                        values = []
                        for group_name in rule.correlation_plan["group_by"]:
                            values.append(str(alert.group_key[group_name]).strip().lower())
                        produced.add(tuple(values))
                except Exception as raised:
                    error = type(raised).__name__ + ": " + str(raised)

                if len(wanted) > 0:
                    with_alerts += 1
                moment = short_time(tick)
                if error is not None:
                    differences.append(moment + " the evaluation raised " + error)
                elif produced != wanted:
                    differences.append(moment + " temporal.py " + str(sorted(produced)) + " reference " + str(sorted(wanted)))
                tick = tick + step

            status = "PASS" if len(differences) == 0 else "FAIL"
            print(status + "   " + name.ljust(21) + " " + str(evaluations).rjust(3) + " ticks, " + str(with_alerts).rjust(2)
                  + " with alerts, " + str(len(differences)) + " differences")
            shown = 0
            for difference in differences:
                if shown == 10:
                    print("         ... and " + str(len(differences) - 10) + " more")
                    break
                print("         - " + difference)
                shown += 1
            total_evaluations += evaluations
            total_differences += len(differences)
    return total_evaluations, total_differences


#--------------------------------------------------------------------------------------------------------------------
#check 3: the scheduler (main.run_window, window after window, for the whole day)
#--------------------------------------------------------------------------------------------------------------------
#the scheduler of main.py does, for every complete window [E - 60 s, E):
#    stats, ok = run_window(os_connector, events_index, executor, atomic_rules, correlation_rules, window, out,
#                           cooldowns, failures)
#with the same "cooldowns" dict from one window to the next. check 3 does exactly that, from "from" to "to" of
#expected.json "scheduler", and collects every alert written to "out" (the local alerts file of main.py).
#
#one alert of the stream = (E, short name of the rule, normalized group values in the order of the group-by), e.g.
#    (datetime(2026, 3, 2, 13, 4), "bf_then_privileged", ("erin", "dc02"))
#
#three answers must be equal:
#  produced   what run_window delivered
#  expected   the list written by hand in expected.json (28 alerts)
#  simulated  the reference evaluator (check 2) + the cooldown rule applied literally: a rule that fires for a group at
#             tick E is alerted, unless an alert of the same rule and group at an earlier tick e still has E < e + L

class OfflineConnector:
    #stands in for OpenSearchConnector in run_window, offline. run_window uses only four of its methods:
    #  search(index, body)          -> answered by MemorySearch
    #  buffer_alert(alert, doc_id)  -> the alert waits in self.buffer
    #  flush()                      -> the buffer goes into self.delivered = {doc_id: alert}. a dict, like an index
    #                                  where a document sent again with the same _id overwrites the old one
    #  discard_buffer()             -> the buffer is emptied (a window that is processed again)
    def __init__(self, search_engine: MemorySearch):
        self.search_engine = search_engine
        self.buffer = []      #[(doc_id, alert as dict)]
        self.delivered = {}   #{doc_id: alert as dict}

    def search(self, index_name: str, body: Dict[str, Any]) -> Dict[str, Any]:
        return self.search_engine.search(index_name, body)

    def buffer_alert(self, alert_dict: Dict[str, Any], batch_size: int = 100, doc_id: Optional[str] = None) -> Optional[FlushResult]:
        self.buffer.append((doc_id, alert_dict))
        return None

    def flush(self) -> FlushResult:
        sent = len(self.buffer)
        for doc_id, alert_dict in self.buffer:
            self.delivered[doc_id] = alert_dict
        self.buffer = []
        return FlushResult(sent=sent)

    def discard_buffer(self) -> int:
        dropped = len(self.buffer)
        self.buffer = []
        return dropped


#the ticks of the scheduler: from, from + step, ..., to
def scheduler_ticks(scheduler: Dict[str, Any]) -> List[datetime]:
    ticks = []
    tick = parse_time(scheduler["from"])
    last = parse_time(scheduler["to"])
    while tick <= last:
        ticks.append(tick)
        tick = tick + timedelta(seconds=scheduler["step_seconds"])
    return ticks


#"13:04 bf_then_privileged erin/dc02": one alert of the stream, for the messages
def stream_label(entry: Tuple[datetime, str, Tuple[str, ...]]) -> str:
    return short_time(entry[0]) + " " + entry[1] + " " + "/".join(entry[2])


#the alerts of expected.json "scheduler", as stream entries
def expected_stream(scheduler: Dict[str, Any]) -> List[Tuple[datetime, str, Tuple[str, ...]]]:
    stream = []
    for window_end, name, values in scheduler["alerts"]:
        normalized = []
        for value in values:
            normalized.append(str(value).strip().lower())
        stream.append((parse_time(window_end), name, tuple(normalized)))
    return stream


#the reference + the cooldown, applied literally
def simulate_scheduler(reference: ReferenceEvaluator, rules: Dict[str, RuleRecord], ticks: List[datetime]
                       ) -> List[Tuple[datetime, str, Tuple[str, ...]]]:
    cooldown_end = {}  #(short name, key) -> the tick from which the group can be alerted again
    stream = []
    for tick in ticks:
        for name in rules:
            plan = rules[name].correlation_plan
            for key in sorted(reference.fires(plan, tick)):
                if (name, key) in cooldown_end and tick < cooldown_end[(name, key)]:
                    continue
                cooldown_end[(name, key)] = tick + reference.lookback(plan)
                stream.append((tick, name, key))
    return stream


#the differences between two streams (empty list = equal)
def compare_streams(produced: List[Tuple[datetime, str, Tuple[str, ...]]], wanted: List[Tuple[datetime, str, Tuple[str, ...]]],
                    wanted_name: str) -> List[str]:
    problems = []
    for entry in wanted:
        if entry not in produced:
            problems.append("missing (" + wanted_name + " has it): " + stream_label(entry))
    for entry in produced:
        if entry not in wanted:
            problems.append("unexpected (" + wanted_name + " does not have it): " + stream_label(entry))
    #the same alert twice in the same window would be equal to itself above: count them too
    if len(produced) != len(set(produced)):
        problems.append("the same alert was delivered twice in one window")
    return problems


#the number of documents in the alerts index (only --opensearch)
def count_validation_alerts(connector: Any) -> int:
    index_url = connector.url + "/" + VALIDATION_ALERTS_INDEX
    connector.session.post(index_url + "/_refresh", timeout=connector.timeout)
    return connector.session.get(index_url + "/_count", timeout=connector.timeout).json()["count"]


def run_scheduler(connector: Any, index: str, db_path: Path, rules: Dict[str, RuleRecord], expected: Dict[str, Any],
                  events: List[Dict[str, Any]]) -> Tuple[int, int]:
    time_field = expected["time_field"]
    scheduler = expected["scheduler"]
    step = timedelta(seconds=scheduler["step_seconds"])
    ticks = scheduler_ticks(scheduler)
    print("\n--- check 3: the scheduler, main.run_window for every " + str(scheduler["step_seconds"]) + " s window from "
          + short_time(ticks[0]) + " to " + short_time(ticks[-1]) + " (" + str(len(ticks)) + " windows)")

    #the rules, the way the scheduler of main.py gets them: the active rules, split into atomic and correlation
    atomic_rules = []
    correlation_rules = []
    for rule in RulesDB(db_path).get_active_rules(schema="native"):
        if rule.rule_type == "atomic":
            atomic_rules.append(rule)
        elif rule.rule_type == "correlation":
            correlation_rules.append(rule)
    print("rules: " + str(len(atomic_rules)) + " atomic, " + str(len(correlation_rules)) + " correlation")

    #the title of an alert -> the short name of expected.json
    name_of_title = {}
    for name in rules:
        name_of_title[rules[name].title] = name

    #REPORTED_SKIPS remembers what was printed for as long as the program runs: emptied, so that this check sees the
    #messages even when it runs a second time in the same program (validate_temporal_mutations.py)
    engine.REPORTED_SKIPS.clear()

    executor = ThreadPoolExecutor(max_workers=4)
    cooldowns = {}           #the same dict for every window, like main.py
    out = io.BytesIO()       #stands in for the alerts file of main.py
    printed = io.StringIO()  #what run_window prints (skipped: ..., failed: ...)
    problems = []
    produced = []            #[(E, short name, normalized values)]
    shown_values = {}        #stream entry -> the group values as the alert shows them
    totals = {"queried": 0, "failed": 0, "atomic": 0, "corr": 0, "suppressed": 0, "rejected": 0, "undelivered": 0}
    all_failures = []
    lines_written = 0
    try:
        for tick in ticks:
            window = (time_field, tick - step, tick)
            failures = []
            position = out.tell()
            with contextlib.redirect_stdout(printed):
                stats, ok = engine.run_window(connector, index, executor, atomic_rules, correlation_rules, window, out,
                                              cooldowns, failures)
            if not ok:
                problems.append(short_time(tick) + ": the window was not processed (ok = False), stats " + json.dumps(stats))
            for name in totals:
                totals[name] += stats[name]
            all_failures.extend(failures)

            #the lines this window added to the alerts file
            for line in out.getvalue()[position:].splitlines():
                lines_written += 1
                alert = json.loads(line)
                if alert["alert_type"] != "correlation":
                    continue
                name = name_of_title.get(alert["rule_title"])
                if name is None:
                    problems.append(short_time(tick) + ": an alert of a rule that is not in expected.json: " + alert["rule_title"])
                    continue
                values = []
                displayed = []
                for group_name in rules[name].correlation_plan["group_by"]:
                    value = alert.get("group_key", {}).get(group_name)
                    values.append(str(value).strip().lower())
                    displayed.append(str(value))
                entry = (tick, name, tuple(values))
                produced.append(entry)
                shown_values[entry] = "/".join(displayed)
    finally:
        executor.shutdown(wait=True)

    #the alerts of the day, in the order of the ticks
    order = list(rules)
    produced.sort(key=lambda entry: (entry[0], order.index(entry[1]), entry[2]))
    print("the alerts delivered (" + str(len(produced)) + "):")
    for entry in produced:
        print("  " + short_time(entry[0]) + "  " + entry[1].ljust(21) + " " + shown_values[entry])

    #1. the hand-written list and the reference + cooldown
    for problem in compare_streams(produced, expected_stream(scheduler), "expected.json"):
        problems.append(problem)
    simulated = simulate_scheduler(ReferenceEvaluator(events, time_field, scheduler["step_seconds"]), rules, ticks)
    for problem in compare_streams(produced, simulated, "the reference"):
        problems.append(problem)

    #2. every skipped rule printed exactly once, nothing else skipped, no failure
    skip_lines = []
    fail_lines = []
    for line in printed.getvalue().splitlines():
        if line.startswith("skipped: "):
            skip_lines.append(line)
        elif line.startswith("failed: "):
            fail_lines.append(line)
    for line in skip_lines:
        print("printed: " + line)
    for title in scheduler["skipped"]:
        times = 0
        for line in skip_lines:
            if line.startswith("skipped: " + title + " | "):
                times += 1
        if times != 1:
            problems.append("'skipped: " + title + "' was printed " + str(times) + " times instead of once")
    if len(skip_lines) != len(scheduler["skipped"]):
        problems.append(str(len(skip_lines)) + " 'skipped' lines, expected " + str(len(scheduler["skipped"])))
    if totals["failed"] > 0 or len(fail_lines) > 0 or len(all_failures) > 0:
        problems.append(str(totals["failed"]) + " failed rule evaluations: " + " | ".join(fail_lines[:3]))

    #3. every line of the alerts file reached the alerts index, each with its own _id
    if isinstance(connector, OfflineConnector):
        delivered = len(connector.delivered)
    else:
        delivered = count_validation_alerts(connector)
    if delivered != lines_written:
        problems.append(str(lines_written) + " alerts written to the file, but " + str(delivered) + " in the alerts index")

    print("windows " + str(len(ticks)) + ", atomic alerts " + str(totals["atomic"]) + ", correlation alerts " + str(totals["corr"])
          + ", suppressed by the cooldown " + str(totals["suppressed"]) + ", failed " + str(totals["failed"])
          + ", in the alerts index " + str(delivered))
    if len(problems) == 0:
        print("PASS   the stream equals expected.json (" + str(len(scheduler["alerts"])) + " alerts) and the reference + cooldown ("
              + str(len(simulated)) + " alerts)")
    else:
        print("FAIL   " + str(len(problems)) + " problem(s):")
        for problem in problems:
            print("         - " + problem)
    return len(produced), len(problems)


#--------------------------------------------------------------------------------------------------------------------
#the real opensearch (--opensearch)
#--------------------------------------------------------------------------------------------------------------------

#loads the events into the validation index, creates the empty alerts index of check 3 and returns the connector.
#both indices are deleted and created again, so a second run does not add the events (or the alerts) twice
def prepare_opensearch(number_of_events: int) -> Any:
    from modules.opensearch.opensearch import OpenSearchConnector
    from modules.parser.config import load_config

    for name in [VALIDATION_INDEX, VALIDATION_ALERTS_INDEX]:
        if not name.startswith("hids-validation-"):
            raise SystemExit("refusing to recreate an index that is not a validation index: " + name)

    config = load_config()
    #index_name = where buffer_alert / flush write the alerts: the validation alerts index, NOT config.alerts_index
    connector = OpenSearchConnector(url=config.url, index_name=VALIDATION_ALERTS_INDEX, username=config.username,
                                    password=config.password, bearer_token=config.bearer_token, timeout=15)
    if not connector.ping():
        raise SystemExit("opensearch does not respond at " + config.url + " (docker start hids-opensearch?)")

    #the alerts index: deleted, then created by init_index with the mapping of the real alerts index (HIDS_ALERTS_MAPPING)
    alerts_url = connector.url + "/" + VALIDATION_ALERTS_INDEX
    if connector.session.head(alerts_url, timeout=connector.timeout).status_code == 200:
        connector.session.delete(alerts_url, timeout=connector.timeout)
    if not connector.init_index():
        raise SystemExit("could not create " + VALIDATION_ALERTS_INDEX)

    index_url = connector.url + "/" + VALIDATION_INDEX
    if connector.session.head(index_url, timeout=connector.timeout).status_code == 200:
        connector.session.delete(index_url, timeout=connector.timeout)

    #no mapping: opensearch guesses it from the events (dynamic mapping), exactly as for the real events index:
    #strings -> text + .keyword, EventID -> long, @timestamp -> date
    settings = {"settings": {"number_of_shards": 1, "number_of_replicas": 0}}
    created = connector.session.put(index_url, data=json.dumps(settings), timeout=connector.timeout)
    if created.status_code != 200:
        raise SystemExit("could not create " + VALIDATION_INDEX + ": " + created.text[:300])

    connector.ingest_file(VALIDATION_INDEX, DATASET_DIR / "events.jsonl")
    #_refresh makes the new documents visible to searches now (by default it happens about once a second)
    connector.session.post(index_url + "/_refresh", timeout=connector.timeout)
    count = connector.session.get(index_url + "/_count", timeout=connector.timeout).json()["count"]
    if count != number_of_events:
        raise SystemExit("the index has " + str(count) + " documents instead of " + str(number_of_events))
    print("opensearch: " + config.url + ", index " + VALIDATION_INDEX + " with " + str(count) + " events, alerts index "
          + VALIDATION_ALERTS_INDEX)
    return connector


def remove_validation_indices(connector: Any) -> None:
    for name in [VALIDATION_INDEX, VALIDATION_ALERTS_INDEX]:
        connector.session.delete(connector.url + "/" + name, timeout=connector.timeout)
    print("indices " + VALIDATION_INDEX + " and " + VALIDATION_ALERTS_INDEX + " deleted (--keep-index to keep them)")


#--------------------------------------------------------------------------------------------------------------------

def main() -> int:
    parser = argparse.ArgumentParser(description="validates the temporal correlations on data/validation/temporal")
    parser.add_argument("--opensearch", action="store_true", help="run against the real opensearch of config.json")
    parser.add_argument("--keep-index", action="store_true", help="with --opensearch: keep the validation indices")
    parser.add_argument("--no-sweep", action="store_true", help="without check 2 (the sweep)")
    parser.add_argument("--no-scheduler", action="store_true", help="without check 3 (the scheduler)")
    parser.add_argument("--page-size", type=int, default=None,
                        help="groups per composite page (default 1000). 1 = every group on its own page, to exercise after_key")
    args = parser.parse_args()

    if args.page_size is not None:
        #temporal.py reads this constant every time it builds a request
        temporal.COMPOSITE_PAGE_SIZE = args.page_size
        print("composite pages of " + str(args.page_size) + " group(s)")

    expected = json.loads((DATASET_DIR / "expected.json").read_text(encoding="utf-8"))
    db_path = import_dataset()
    rules = load_rules(expected, db_path)
    events = load_events()
    print("events: " + str(len(events)))

    connector = None
    if args.opensearch:
        connector = prepare_opensearch(len(events))
        search = connector
        index = VALIDATION_INDEX
        print("search engine: the real opensearch")
    else:
        search = MemorySearch(events)
        index = "memory"
        print("search engine: MemorySearch (offline)")

    try:
        passed, failed = run_checks(search, index, rules, expected)
        evaluations = 0
        differences = 0
        if not args.no_sweep:
            evaluations, differences = run_sweep(search, index, rules, expected, events)
        scheduler_alerts = 0
        scheduler_problems = 0
        if not args.no_scheduler:
            if connector is not None:
                scheduler_connector = connector
            else:
                scheduler_connector = OfflineConnector(MemorySearch(events))
            scheduler_alerts, scheduler_problems = run_scheduler(scheduler_connector, index, db_path, rules, expected, events)
    finally:
        if connector is not None:
            if not args.keep_index:
                remove_validation_indices(connector)
            connector.close()

    print("\nresult: " + str(passed) + "/" + str(passed + failed) + " hand-written checks passed", end="")
    if not args.no_sweep:
        print(", sweep: " + str(evaluations) + " evaluations, " + str(differences) + " differences", end="")
    if not args.no_scheduler:
        print(", scheduler: " + str(scheduler_alerts) + " alerts, " + str(scheduler_problems) + " problems", end="")
    print()
    if failed == 0 and differences == 0 and scheduler_problems == 0:
        print("OK")
        return 0
    print("FAILED")
    return 1


if __name__ == "__main__":
    sys.exit(main())
