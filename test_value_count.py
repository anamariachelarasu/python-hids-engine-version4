import copy
from datetime import datetime, timezone

import pytest

from modules.database.rules_db import RuleRecord
from modules.parser.value_count import (
    PRECISION_THRESHOLD,
    evaluate_value_count,
    value_count_query,
)

UTC = timezone.utc
START = datetime(2026, 12, 8, 10, 9, 0, tzinfo=UTC)
END = datetime(2026, 12, 8, 10, 10, 0, tzinfo=UTC)
WINDOW = ("@timestamp", START, END)  # scheduler step = 60 s


def ms(hour, minute, second=0):
    return int(datetime(2026, 12, 8, hour, minute, second, tzinfo=UTC).timestamp() * 1000)


# ---------------------------------------------------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------------------------------------------------

def make_plan(**overrides):
    plan = {
        "v": 1,
        "type": "value_count",
        "rule_id": "bruteforce-password-reset",
        "group_by": ["TargetUserName"],
        "fields": ["TargetUserName.keyword"],
        "count_field": "Hostname.keyword",
        "source_count_field": "Hostname",
        "query": 'Channel:("Security") AND EventID:(4724)',
        "lookback": 300,
        "condition": {"op": "gte", "count": 10},
    }
    plan.update(overrides)
    return plan


def make_rule(plan=None):
    return RuleRecord(
        title="Bruteforce via password reset",
        query_body={},
        source_path="correlation/bruteforce.yml",
        rule_type="correlation",
        rule_id="bruteforce-password-reset",
        level="high",
        correlation_plan=plan if plan is not None else make_plan(),
    )


def bucket(user, doc_count, distinct, first=(10, 5), last=(10, 9)):
    return {
        "key": {"f0": user},
        "doc_count": doc_count,
        "distinct": {"value": distinct},
        "first_seen": {"value": ms(*first)},
        "last_seen": {"value": ms(*last)},
    }


def page(buckets, after_key=None):
    result = {"buckets": buckets}
    if after_key is not None:
        result["after_key"] = after_key
    return {"aggregations": {"groups": result}}


class FakeOS:
    # returns the prepared responses one by one and remembers every request body
    def __init__(self, responses):
        self.responses = list(responses)
        self.requests = []

    def search(self, index, body):
        self.requests.append((index, copy.deepcopy(body)))
        return self.responses.pop(0)


def run(responses, plan=None):
    os_connector = FakeOS(responses)
    alerts = evaluate_value_count(os_connector, "windows-events", make_rule(plan), WINDOW)
    return alerts, os_connector


# ---------------------------------------------------------------------------------------------------------------------
# threshold: the cases of the rule "Bruteforce via password reset"
# ---------------------------------------------------------------------------------------------------------------------

def test_nine_distinct_hosts_does_not_fire():
    alerts, _ = run([page([bucket("admin", 9, 9)])])
    assert alerts == []


def test_ten_distinct_hosts_fires():
    alerts, _ = run([page([bucket("admin", 14, 10)])])
    assert len(alerts) == 1
    alert = alerts[0].to_dict()
    assert alert["alert_type"] == "correlation"
    assert alert["rule_title"] == "Bruteforce via password reset"
    assert alert["group_key"] == {"TargetUserName": "admin"}
    assert alert["event_count"] == 14
    assert alert["summary_data"]["distinct_count"] == 10
    assert alert["summary_data"]["count_field"] == "Hostname"
    assert alert["summary_data"]["condition"] == "gte 10"
    assert alert["summary_data"]["first_seen"] == "2026-12-08T10:05:00.000Z"
    assert alert["summary_data"]["last_seen"] == "2026-12-08T10:09:00.000Z"


def test_same_host_many_events_counts_one():
    # 40 events but a single distinct host: many events must not reach the threshold
    alerts, _ = run([page([bucket("bob", 40, 1)])])
    assert alerts == []


def test_zero_distinct_never_fires_even_if_condition_allows_it():
    # events exist but none has the count field (or only empty strings): distinct = 0
    plan = make_plan(condition={"op": "gte", "count": 0})
    alerts, _ = run([page([bucket("carol", 5, 0)])], plan)
    assert alerts == []


def test_gt_operator_is_strict():
    plan = make_plan(condition={"op": "gt", "count": 10})
    assert run([page([bucket("admin", 14, 10)])], plan)[0] == []
    assert len(run([page([bucket("admin", 14, 11)])], plan)[0]) == 1


def test_only_groups_over_threshold_fire_and_alerts_are_sorted():
    buckets = [bucket("zoe", 12, 10), bucket("bob", 40, 1), bucket("anna", 11, 10), bucket("carol", 9, 9)]
    alerts, _ = run([page(buckets)])
    assert [a.group_key["TargetUserName"] for a in alerts] == ["anna", "zoe"]


def test_case_variants_are_separate_groups():
    # documented behaviour: "Admin" and "admin" are two groups, distinct counts cannot be merged by sum
    alerts, _ = run([page([bucket("Admin", 10, 10), bucket("admin", 10, 10)])])
    assert len(alerts) == 2


# ---------------------------------------------------------------------------------------------------------------------
# pagination and no group-by
# ---------------------------------------------------------------------------------------------------------------------

def test_pagination_follows_after_key():
    first = page([bucket("anna", 11, 10)], after_key={"f0": "anna"})
    second = page([bucket("bob", 12, 10)])  # no after_key: last page
    alerts, os_connector = run([first, second])

    assert [a.group_key["TargetUserName"] for a in alerts] == ["anna", "bob"]
    assert len(os_connector.requests) == 2
    first_composite = os_connector.requests[0][1]["aggs"]["groups"]["composite"]
    second_composite = os_connector.requests[1][1]["aggs"]["groups"]["composite"]
    assert "after" not in first_composite
    assert second_composite["after"] == {"f0": "anna"}


def test_empty_page_stops_pagination():
    alerts, os_connector = run([page([])])
    assert alerts == []
    assert len(os_connector.requests) == 1


def test_no_group_by_uses_one_request_without_composite():
    plan = make_plan(group_by=[], fields=[])
    response = {
        "hits": {"total": {"value": 25}},
        "aggregations": {
            "distinct": {"value": 10},
            "first_seen": {"value": ms(10, 5)},
            "last_seen": {"value": ms(10, 9)},
        },
    }
    alerts, os_connector = run([response], plan)

    assert len(os_connector.requests) == 1
    body = os_connector.requests[0][1]
    assert body["track_total_hits"] is True
    assert "composite" not in str(body["aggs"])
    assert len(alerts) == 1
    assert alerts[0].group_key == {}
    assert alerts[0].event_count == 25
    assert alerts[0].summary_data["distinct_count"] == 10


def test_no_group_by_without_events_gives_no_alert():
    plan = make_plan(group_by=[], fields=[])
    response = {"hits": {"total": {"value": 0}}, "aggregations": {"distinct": {"value": 0}}}
    assert run([response], plan)[0] == []


# ---------------------------------------------------------------------------------------------------------------------
# the request sent to opensearch
# ---------------------------------------------------------------------------------------------------------------------

def test_query_has_cardinality_precision_and_window():
    _, os_connector = run([page([])])
    index, body = os_connector.requests[0]

    assert index == "windows-events"
    assert body["size"] == 0

    sub = body["aggs"]["groups"]["aggs"]
    assert sub["distinct"]["cardinality"]["field"] == "Hostname.keyword"
    assert sub["distinct"]["cardinality"]["precision_threshold"] == PRECISION_THRESHOLD

    filters = body["query"]["bool"]["filter"]
    assert filters[0]["query_string"]["query"] == 'Channel:("Security") AND EventID:(4724)'
    # lookback 300 s > step 60 s: the window is [10:05, 10:10)
    assert filters[1]["range"]["@timestamp"] == {"gte": "2026-12-08T10:05:00.000Z", "lt": "2026-12-08T10:10:00.000Z"}


def test_window_is_never_shorter_than_scheduler_step():
    plan = make_plan(lookback=0)
    _, os_connector = run([page([])], plan)
    rng = os_connector.requests[0][1]["query"]["bool"]["filter"][1]["range"]["@timestamp"]
    assert rng == {"gte": "2026-12-08T10:09:00.000Z", "lt": "2026-12-08T10:10:00.000Z"}


def test_empty_string_is_excluded_on_keyword_count_field():
    body = value_count_query(make_plan(), ("@timestamp", START, END))
    assert body["query"]["bool"]["must_not"] == [{"term": {"Hostname.keyword": ""}}]


def test_no_empty_string_exclusion_on_numeric_count_field():
    plan = make_plan(count_field="EventID")
    body = value_count_query(plan, ("@timestamp", START, END))
    assert "must_not" not in body["query"]["bool"]


def test_ecs_mapped_fields_are_used_in_the_request():
    plan = make_plan(fields=["user.target.name.keyword"], count_field="host.name.keyword")
    body = value_count_query(plan, ("@timestamp", START, END))
    composite = body["aggs"]["groups"]["composite"]
    assert composite["sources"] == [{"f0": {"terms": {"field": "user.target.name.keyword"}}}]
    assert body["aggs"]["groups"]["aggs"]["distinct"]["cardinality"]["field"] == "host.name.keyword"


# ---------------------------------------------------------------------------------------------------------------------
# alert content
# ---------------------------------------------------------------------------------------------------------------------

def test_alert_window_and_timestamp():
    alerts, _ = run([page([bucket("admin", 14, 10)])])
    alert = alerts[0].to_dict()
    assert alert["time_window_start"] == "2026-12-08T10:05:00.000Z"
    assert alert["time_window_end"] == "2026-12-08T10:10:00.000Z"
    assert alert["@timestamp"] == "2026-12-08T10:10:00.000Z"


def test_hostname_is_taken_from_the_group_key():
    plan = make_plan(group_by=["Hostname"], fields=["Hostname.keyword"], count_field="TargetUserName.keyword")
    response = page([{"key": {"f0": "DC01"}, "doc_count": 12, "distinct": {"value": 10},
                      "first_seen": {"value": ms(10, 5)}, "last_seen": {"value": ms(10, 9)}}])
    alerts, _ = run([response], plan)
    assert alerts[0].hostname == "DC01"


# ---------------------------------------------------------------------------------------------------------------------
# rules that must not be evaluated
# ---------------------------------------------------------------------------------------------------------------------

def test_wrong_plan_type_raises():
    with pytest.raises(ValueError, match="not a value_count plan"):
        run([], make_plan(type="temporal"))


def test_skip_reason_raises():
    with pytest.raises(ValueError, match="skipped at import"):
        run([], make_plan(skip_reason="unresolved reference(s): x"))


def test_empty_scheduler_window_raises():
    os_connector = FakeOS([])
    with pytest.raises(ValueError, match="empty scheduler window"):
        evaluate_value_count(os_connector, "windows-events", make_rule(), ("@timestamp", END, END))