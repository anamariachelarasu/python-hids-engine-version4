from pathlib import Path
from functools import lru_cache
import threading
from sigma.backends.opensearch import OpensearchLuceneBackend
from sigma.processing.pipeline import ProcessingPipeline
from sigma.rule import SigmaRule, SigmaLogSource
from sigma.correlations import SigmaCorrelationRule
from modules.parser.logsource_mapping import logsource_filter
from typing import Dict, Any, Optional, List

# atomic rule = one rule --> one search
#correlation rule = conting results of ther rules

MAX_CLAUSES = 500

#every string field of an events index created with the events template has: 1) text; 2) keyword, exact; 3) keyword, lowercase
#paths, accounts and host names are case-insensitive on windows
GROUPING_SUBFIELD = "lower"
NUMERIC_FIELDS = ["eventid"]


#name of the field an aggregation groups on
def grouping_field(index_field: str) -> str:
    suffix = "." + GROUPING_SUBFIELD
    if index_field.endswith(suffix):
        return index_field
    if index_field.endswith(".keyword"):
        index_field = index_field[: -len(".keyword")]
    if index_field.strip().lower() in NUMERIC_FIELDS:
        return index_field
    return index_field + suffix


#name of the field inside the event document (_source) for a grouping field. the alerts show the value read from there,
#written as in the event, not the lowercase value the aggregation grouped on
def source_field(aggregation_field: str) -> str:
    for suffix in ["." + GROUPING_SUBFIELD, ".keyword"]:
        if aggregation_field.endswith(suffix):
            return aggregation_field[: -len(suffix)]
    return aggregation_field


#true for a field that holds strings as keywords (exact or lowercase), where "" is a possible value
def is_keyword_field(field_name: str) -> bool:
    return field_name.endswith(".keyword") or field_name.endswith("." + GROUPING_SUBFIELD)


DEFAULT_PIPELINE_PATH = Path(__file__).resolve().parent.parent / "pipelines" / "opensearch_custom.yml"

#loads and returns ECS (Elastic Common Schema) Processing Pipeline from the YAML configuration
#this pipeline translates standard Sigma field names to ECS field names and prefixes unmapped fields with winlog.event_data."something"
def get_elastic_pipeline(pipeline_path: str | Path = DEFAULT_PIPELINE_PATH) -> ProcessingPipeline:
    path = Path(pipeline_path)
    if not path.is_file():
        raise FileNotFoundError(f"Pipeline file not found: {path}")
    return ProcessingPipeline.from_yaml(path.read_text(encoding="utf-8"))

pipeline = get_elastic_pipeline()
BACKEND_ECS = OpensearchLuceneBackend(processing_pipeline=pipeline)
BACKEND_NATIVE = OpensearchLuceneBackend()

#separate pipeline instance, used only to map single field names (group-by fields of correlation rules)
_FIELD_PIPELINE = get_elastic_pipeline()
_FIELD_PIPELINE_LOCK = threading.Lock()

#the field is mapped by running the SAME pipeline as the atomic queries on a one-field probe rule,
#so the category/service mappings and the winlog.event_data. prefix are applied exactly the same way
#(a flat dict of all mappings ignored the logsource conditions and the prefix)
@lru_cache(maxsize=None)
def _map_field_ecs(field_name: str, product: Optional[str], category: Optional[str], service: Optional[str]) -> str:
    logsource = {}
    if product:
        logsource["product"] = product
    if category:
        logsource["category"] = category
    if service:
        logsource["service"] = service

    probe = SigmaRule.from_dict({
        "title": "field mapping probe",
        "logsource": logsource,
        "detection": {"sel": {field_name: "x"}, "condition": "sel"},
    })
    #pipeline.apply() keeps state on the pipeline object
    with _FIELD_PIPELINE_LOCK:
        _FIELD_PIPELINE.apply(probe)
    return probe.detection.detections["sel"].detection_items[0].field

#returns the field name used in the events index for the given schema
#logsource = logsource of the rule the field belongs to (for correlations: the referenced atomic rule)
def map_field(field_name: str, schema: str = "native", logsource: Optional[SigmaLogSource] = None) -> str:
    if schema == "native":
        return field_name
    product = getattr(logsource, "product", None) or "windows"
    category = getattr(logsource, "category", None)
    service = getattr(logsource, "service", None)
    return _map_field_ecs(field_name, product, category, service)

#lucene clause that restricts a rule to the channels / event ids of its logsource
#(e.g. process_creation -> sysmon 1 / security 4688). the backends add no logsource condition by themselves, so
#a process_creation rule like Image:*\7z.exe also matched sysmon 3, 7, 11, 12, 13 events of the same process,
#and service rules that only check EventID matched the same event id of any other channel.
#Channel is queried on the plain field: with dynamic mapping it is text, so "security" and "Security" both match
#(the datasets contain both); the .keyword subfield would be case sensitive and miss events.
#an unmapped logsource adds nothing (the rule is not restricted on a guess)
def logsource_clause(logsource: Optional[SigmaLogSource], schema: str = "native") -> Optional[str]:
    channels, event_ids = logsource_filter(logsource)
    parts: List[str] = []
    if channels:
        field = map_field("Channel", schema=schema, logsource=logsource)
        values = " OR ".join(f'"{ch}"' for ch in channels)
        parts.append(f"{field}:({values})")
    if event_ids:
        field = map_field("EventID", schema=schema, logsource=logsource)
        values = " OR ".join(str(eid) for eid in event_ids)
        parts.append(f"{field}:({values})")
    return " AND ".join(parts) if parts else None


def translate_atomic_rule(rule: SigmaRule, timeframe: str = "now-15m", size: int = 500, schema: str = "native") -> Optional[Dict[str, Any]]:
    #step 1 -- generate Lucene query strings from Sigma AST
    backend = BACKEND_NATIVE if schema == "native" else BACKEND_ECS

    try:
        query_strings: List[str] = backend.convert_rule(rule)
    except Exception:
        query_strings = None
        
    if not query_strings:
        return None

    #step 2 -- if a rule produces several queries, they are wrapped in parentheses and joined with OR
    if len(query_strings) == 1:
        full_query = query_strings[0]
    else:
        parts: List[str] = []
        for i in range(len(query_strings)): #bp
            parts.append("(" + query_strings[i] + ")")
        #check the number of generated query parts against a maximum allowed clauses
        if len(parts) <= MAX_CLAUSES:
            full_query = " OR ".join(parts)
        else:
            print(f"{rule.title} is exceeding the number of maximum clauses")
            return None

    #restrict the query to the logsource of the rule (the stored lucene query is also the correlation reference query)
    ls_clause = logsource_clause(rule.logsource, schema=schema)
    if ls_clause:
        full_query = f"{ls_clause} AND ({full_query})"

    # guard against massive Lucene queries whose wildcard expansion exceeds Lucene's 10240 nested clause limit
    if len(full_query) > 25000:
        print(f"{rule.title} skipped: query length ({len(full_query)} chars) exceeds safe Lucene clause limit")
        return None

    #step 3 -- build filters list
    filters: List[Dict[str, Any]] = [
        {
            "query_string": {
                "query": full_query,
                "analyze_wildcard": True,
                "default_operator": "AND"
            }
        }
    ]

    if timeframe and timeframe.lower() != "all":
        filters.append({
            "range": {
                "@timestamp": {
                    "gte": timeframe,
                    "lte": "now"
                }
            }
        })

    #step 4 -- construct opensearch Query DSL
    query_body: Dict[str, Any] = {
        "size": size,
        "query": {
            "bool": {
                "filter": filters
            }
        }
    }

    return query_body

#ref_logsource = logsource of the referenced atomic rule, needed to map the group-by fields like the atomic query (ecs)
def translate_correlation_rule(corr_rule: SigmaCorrelationRule, ref_query: Optional[str] = None, timeframe: Optional[str] = None, schema: str = "native",
                               ref_logsource: Optional[SigmaLogSource] = None) -> Dict[str, Any]:
    # step 1 -- Determine timeframe
    #timespan: 5m
    if timeframe and timeframe.lower() == "all":
        tf = None
    elif timeframe:
        tf = timeframe
    elif corr_rule.timespan and corr_rule.timespan.spec:
        tf = "now-" + str(corr_rule.timespan.spec)
    else:
        tf = "now-5m"

    # step 2 -- Determine threshold count
    '''
    condition:
        gte: 5
    '''
    min_count = 1
    if corr_rule.condition and corr_rule.condition.count is not None:
        min_count = int(corr_rule.condition.count)

    # step 3 -- Build filter list imperatively
    filters: List[Dict[str, Any]] = []

    #reference query like in the rule you might have: rule: -failed_login and for that youwill need a query
    if ref_query:
        filters.append({
            "query_string": {
                    "query": ref_query,
                    "analyze_wildcard": True,
                    "default_operator": "AND"
            }
        })

    # add time range filter unless all
    if tf and tf.lower() != "all":
        filters.append({
            "range": {
                "@timestamp": {
                    "gte": tf,
                    "lte": "now"
                }
            }
        })

    # step 4 -- Build group-by terms imperatively
    '''
    group-by:
        - TargetUserName
        - Hostname
    '''
    terms_list: List[Dict[str, str]] = []
    if corr_rule.group_by:
        for raw_field in corr_rule.group_by:
            mapped = map_field(raw_field, schema=schema, logsource=ref_logsource)
            #terms needs a keyword field, not the text field: the lowercase subfield, so the grouping ignores case
            #for example TargetImage -> TargetImage.lower, EventID -> EventID
            terms_list.append({"field": grouping_field(mapped)})

    # step 5 -- Construct OpenSearch Query DSL with aggregation
    
    #only one element in group-by
    if len(terms_list) == 1:
            aggs_body = {
                "terms": {
                    "field": terms_list[0]["field"],
                    "size": 1000,
                    "min_doc_count": min_count
                }
            }
    elif len(terms_list) > 1:
        aggs_body = {
            "multi_terms": {
                "terms": terms_list,
                "size": 1000, #without adding the size, opensearch returns only the 10 largest groups, so a reule grouped by TargetUserName + Hostname would mmiss anything outside the top 10 in a window
                "min_doc_count": min_count
            }
        }
    else:
        #without group-by
        aggs_body = {
            "value_count": {
                "field": "_id"
            }
        }

    query_body: Dict[str, Any] = {
        "size": 0,
        "query": {
            "bool": {
                "filter": filters
            }
        },
        "aggs": {
            "correlation_buckets": aggs_body
        }
    }
    return query_body