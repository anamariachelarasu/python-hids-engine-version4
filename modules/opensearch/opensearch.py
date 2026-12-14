import logging
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Iterator, Tuple
from modules.parser.events import read_events
import orjson
import requests
from requests.auth import HTTPBasicAuth
from urllib3.util.retry import Retry

import queue
import threading
from concurrent.futures import ThreadPoolExecutor

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

#https://docs.opensearch.org/latest/mappings/
HIDS_ALERTS_MAPPING = {
    "mappings": {
        "properties": {
            "@timestamp": {"type": "date"},
            "alert_type": {"type": "keyword"},
            "rule_title": {"type": "keyword"},
            "rule_id": {"type": "keyword"},
            "rule_level": {"type": "keyword"},
            "source_path": {"type": "keyword"},
            "hostname": {"type": "keyword"},
            "rule_tags": {"type": "keyword"},
            "description": {"type": "text"},
            "event_count": {"type": "integer"},
            "time_window_start": {"type": "date"},
            "time_window_end": {"type": "date"},
        
            "group_key": {
                "type": "object",
                "dynamic": True
            },
            "summary_data": {
                "type": "object",
                "dynamic": True
            }
        }
    },
    "settings": {
        "number_of_shards": 1,
        "number_of_replicas": 0
    }
}

#"ignore_above": 256 is kept from the default mapping: a longer value (a long CommandLine) is not stored in the
#keyword fields, it stays searchable only as text. the same limit on both keyword fields keeps them comparable.
EVENTS_NORMALIZER = "lowercase_normalizer"
EVENTS_LOWER_SUBFIELD = "lower"

#opensearch refuses a mapping with more than index.mapping.total_fields.limit fields (default 1000), and every
#subfield counts. with ".lower", one string field of an event is 3 fields (text, keyword, lower): the 369 string
#fields of the APT29 events alone are 1107 fields. Windows events have many different EventData names, so the log
#index templates of the Beats (Winlogbeat) use 10000; the same value is used here
EVENTS_TOTAL_FIELDS_LIMIT = 10000

EVENTS_TEMPLATE_BODY = {
    "settings": {
        "mapping": {"total_fields": {"limit": EVENTS_TOTAL_FIELDS_LIMIT}},
        "analysis": {
            "normalizer": {
                EVENTS_NORMALIZER: {
                    "type": "custom",
                    "filter": ["lowercase"],
                }
            }
        }
    },
    "mappings": {
        "dynamic_templates": [
            {
                "strings_with_lowercase_keyword": {
                    "match_mapping_type": "string",
                    "mapping": {
                        "type": "text",
                        "fields": {
                            "keyword": {"type": "keyword", "ignore_above": 256},
                            EVENTS_LOWER_SUBFIELD: {"type": "keyword", "ignore_above": 256, "normalizer": EVENTS_NORMALIZER},
                        },
                    },
                }
            }
        ]
    },
}


#name of the template that belongs to one events index. example: "windows-events" -> "hids-events-windows-events"
def events_template_name(events_index: str) -> str:
    return "hids-events-" + events_index


#result of one flush
@dataclass
class FlushResult:
    sent: int = 0       #indexed by opensearch
    rejected: int = 0   #refused for good (e.g. mapping error): sending them again would fail the same way, they are dropped
    pending: int = 0    #transient failure (network, http error, 429 / 5xx): put back in the buffer for the next flush

    @property
    def ok(self) -> bool:
        return self.pending == 0

#connectivity check and opensearch node identification    -- ping
class OpenSearchConnector:
    def __init__(self, url: str = "http://localhost:9200", index_name: str = "hids-alerts", username: Optional[str] = None,
                 password: Optional[str] = None, bearer_token: Optional[str] = None, client_cert: Optional[str] = None,
                 client_key: Optional[str] = None, verify_ssl: bool = False, timeout: int = 90, pool_size=50):
        
        self.url = url.rstrip("/")
        self.index_name = index_name
        self.timeout = timeout
        self.session = requests.Session()

        #configure retry policy for transient errors and search queue saturation  (http 429)
        #include POST because opensearch _search and _bulk endpoints use POST
        retry_strategy = Retry(total=3, backoff_factor=0.5, allowed_methods=["HEAD", "GET", "POST", "DELETE", "PUT"], status_forcelist=[429, 502, 503, 504], raise_on_status=False)

        #size the connection pool to match concurrent worker threads
        adapter = requests.adapters.HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size, max_retries=retry_strategy,)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        self.session.verify = verify_ssl



        if bearer_token:
            self.session.headers.update({"Authorization": f"Bearer {bearer_token}"})
        elif username and password:
            self.session.auth = HTTPBasicAuth(username, password)

        if client_cert and client_key:
            self.session.cert = (client_cert, client_key)

        self.session.headers.update({"Content-Type": "application/json"})
        #(document _id or None, alert)
        self.buffer: List[Tuple[Optional[str], Dict[str, Any]]] = []
        #lock for thread-safe access to alert buffer
        self._buffer_lock = threading.Lock()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    def close(self):
        res = self.flush()
        if res.pending:
            log.error(f"close: {res.pending} alerts could not be delivered to opensearch and are lost")
        self.session.close()

    def ping(self) -> bool:
        try:
            res = self.session.get(f"{self.url}/", timeout=self.timeout)
            if res.status_code == 200:
                log.info("Connected to OpenSearch.")
                return True
            return False
        except requests.RequestException:
            return False

    #open a PIT point in time 
    #POST /{index_pattern}/_search/point_in_time?keep_alive={keep_alive}
    def open_pit(self, index_pattern:str, keep_alive: str="2m") -> Optional[str]:
        url = f"{self.url}/{index_pattern}/_search/point_in_time?keep_alive={keep_alive}"
        try:
            res = self.session.post(url, timeout=self.timeout)
            if res.status_code == 200:
                data = res.json()
                pit_id = data.get("pit_id")
                return pit_id
            else:
                log.error(f"error: opensearch pit CREATE on: POST {self.url}/{index_pattern}/_search/point_in_time?keep_alive={keep_alive} : {res.text}")
                return None
        except requests.RequestException as e:
            log.error(f"error: opensearch pit OPEN on: POST {self.url}/{index_pattern}/_search/point_in_time?keep_alive={keep_alive} : {e}")
            return None

    #close a pit for freeing data resources from opensearch cluster
    def close_pit(self, pit_id: str) -> bool:
        url = f"{self.url}/_search/point_in_time"
        try:
            res = self.session.delete(url, data = orjson.dumps({"pit_id": [pit_id]}), timeout=self.timeout)
            return res.status_code == 200
        
        except requests.RequestException as e:
            log.error(f"error: opensearch pit CLOSE: {pit_id} : {e}")
            return False

    #alert index needs to exists before writing in it, having my mapping
    def init_index(self) -> bool:
        try:
            head = self.session.head(f"{self.url}/{self.index_name}", timeout=self.timeout)
            #returns 200 if the index exists, 404 if not
            if head.status_code == 200:
                return True
            #if index doesn't exists PUT /{index} having HIDS_ELRTS_MAPPING as body
            res = self.session.put(f"{self.url}/{self.index_name}", data=orjson.dumps(HIDS_ALERTS_MAPPING), timeout=self.timeout,)
            return res.status_code in (200, 201)
        except requests.RequestException as e:
            log.warning(f"init_index failed: {e}")
            return False

    #creates (or updates) the index template of an events index: PUT _index_template/hids-events-<events_index>
    #it must exist BEFORE the index is created, before the first ingest_file into it, because a template is applied only when an index is created. sending it again is harmless because PUT replaces the template with the same content.
    #returns true when opensearch accepted the template
    def init_events_template(self, events_index: str) -> bool:
        body = {
            "index_patterns": [events_index],
            #a composable template with a higher priority wins over another one matching the same name
            "priority": 100,
            "template": EVENTS_TEMPLATE_BODY,
        }
        url = f"{self.url}/_index_template/{events_template_name(events_index)}"
        try:
            res = self.session.put(url, data=orjson.dumps(body), timeout=self.timeout)
            if res.status_code in (200, 201):
                return True
            log.warning(f"init_events_template: PUT {url} returned http {res.status_code}: {res.text[:300]}")
            return False
        except requests.RequestException as e:
            log.warning(f"init_events_template failed: {e}")
            return False

    #true when the index exists and its mapping already has the lowercase subfield (created with the template).
    #an index created before the template has only ".keyword": its events must be migrated
    def events_index_has_lower_fields(self, events_index: str) -> Optional[bool]:
        try:
            res = self.session.get(f"{self.url}/{events_index}/_mapping", timeout=self.timeout)
            if res.status_code == 404:
                return None#the index does not exist yet, the template will be applied when it is created
            res.raise_for_status()
            mappings = res.json()[events_index]["mappings"]
            for template in mappings.get("dynamic_templates", []):
                if "strings_with_lowercase_keyword" in template:
                    return True
            return False
        except (requests.RequestException, KeyError, ValueError) as e:
            log.warning(f"events_index_has_lower_fields failed: {e}")
            return None

    #----------------------------------------------------------------------------------------------------------------
    #migration of an events index created BEFORE its template (case-insensitive grouping, step 4)
    #----------------------------------------------------------------------------------------------------------------
    #a template is applied only when an index is created, so an index that already exists has no ".lower" fields.
    #the migration adds them IN PLACE, without deleting or copying the events:
    #  1. the normalizer is added to the index settings. analysis settings can be changed only while the index is
    #     CLOSED (it accepts no searches and no writes for those few seconds): _close -> PUT _settings -> _open
    #  2. PUT _mapping adds the subfield "lower" to every existing text field, and the dynamic template for the fields
    #     that will appear later. a new subfield may be added to an existing field; nothing that exists is changed
    #  3. a new subfield is filled only when a document is indexed. _update_by_query (without a script) indexes every
    #     document again with its own unchanged _source, so the "lower" values are created for all the old events
    #the events, their _id and their _source stay the same. running the migration twice is harmless: every step
    #checks first whether it is needed.
    #production alternative: reindex into a new index made by the template, then move an alias to it. here the
    #engine reads the index by its own name, so the in-place migration keeps everything as it is.

    #every text field of a mapping that has no "lower" subfield yet, as a dotted path. example: ["Hostname", "SourceImage"]
    @staticmethod
    def text_fields_without_lower(properties: Dict[str, Any], prefix: str = "") -> List[str]:
        result = []
        for name in properties:
            definition = properties[name]
            path = prefix + name
            if "properties" in definition:
                #an object field (for example "host": {"properties": {"name": ...}}): its fields are inside
                result.extend(OpenSearchConnector.text_fields_without_lower(definition["properties"], path + "."))
            elif definition.get("type") == "text" and EVENTS_LOWER_SUBFIELD not in definition.get("fields", {}):
                result.append(path)
        return result

    #the same properties, with "lower" added next to "keyword" in every text field (the input is not changed).
    #example: {"Hostname": {"type": "text", "fields": {"keyword": {...}}}}
    #      -> {"Hostname": {"type": "text", "fields": {"keyword": {...}, "lower": {"type": "keyword", "ignore_above": 256, "normalizer": ...}}}}
    @staticmethod
    def properties_with_lower(properties: Dict[str, Any]) -> Dict[str, Any]:
        result = {}
        for name in properties:
            definition = properties[name]
            if "properties" in definition:
                result[name] = {"properties": OpenSearchConnector.properties_with_lower(definition["properties"])}
            elif definition.get("type") == "text":
                fields = dict(definition.get("fields", {}))
                fields[EVENTS_LOWER_SUBFIELD] = {"type": "keyword", "ignore_above": 256, "normalizer": EVENTS_NORMALIZER}
                new_definition = dict(definition)
                new_definition["fields"] = fields
                result[name] = new_definition
        return result

    #step 1: adds the normalizer to the settings of the index (closes and opens the index only if it is missing)
    def add_events_normalizer(self, events_index: str) -> bool:
        res = self.session.get(f"{self.url}/{events_index}/_settings", timeout=self.timeout)
        res.raise_for_status()
        analysis = res.json()[events_index]["settings"]["index"].get("analysis", {})
        if EVENTS_NORMALIZER in analysis.get("normalizer", {}):
            return False        #already there

        settings = {"analysis": EVENTS_TEMPLATE_BODY["settings"]["analysis"]}
        self.session.post(f"{self.url}/{events_index}/_close", timeout=self.timeout).raise_for_status()
        try:
            res = self.session.put(f"{self.url}/{events_index}/_settings", data=orjson.dumps(settings), timeout=self.timeout)
            res.raise_for_status()
        finally:
            #the index must be opened again even when the settings were refused
            self.session.post(f"{self.url}/{events_index}/_open?wait_for_active_shards=1", timeout=self.timeout).raise_for_status()
        return True

    #step 2: adds "lower" to the existing text fields and the dynamic template for the future ones.
    #the limit of fields is raised first (a dynamic setting: no need to close the index), because every "lower"
    #is one more field (see EVENTS_TOTAL_FIELDS_LIMIT). returns the number of text fields that received "lower"
    def add_events_lower_fields(self, events_index: str) -> int:
        limit = {"index.mapping.total_fields.limit": EVENTS_TOTAL_FIELDS_LIMIT}
        res = self.session.put(f"{self.url}/{events_index}/_settings", data=orjson.dumps(limit), timeout=self.timeout)
        res.raise_for_status()

        res = self.session.get(f"{self.url}/{events_index}/_mapping", timeout=self.timeout)
        res.raise_for_status()
        properties = res.json()[events_index]["mappings"].get("properties", {})
        missing = self.text_fields_without_lower(properties)

        body = {
            "dynamic_templates": EVENTS_TEMPLATE_BODY["mappings"]["dynamic_templates"],
            "properties": self.properties_with_lower(properties),
        }
        res = self.session.put(f"{self.url}/{events_index}/_mapping", data=orjson.dumps(body), timeout=self.timeout)
        if res.status_code not in (200, 201):
            raise RuntimeError(f"PUT {events_index}/_mapping returned http {res.status_code}: {res.text[:300]}")
        return len(missing)

    #step 3: indexes every document again, so the new subfields are filled. it runs as a background task in
    #opensearch (wait_for_completion=false) and is followed until it ends. returns the task result:
    #{"total": ..., "updated": ..., "failures": [...], "took": ms}
    def refill_events_index(self, events_index: str, poll_seconds: float = 2.0) -> Dict[str, Any]:
        url = (f"{self.url}/{events_index}/_update_by_query"
               f"?conflicts=proceed&refresh=true&wait_for_completion=false&slices=auto")
        res = self.session.post(url, timeout=self.timeout)
        res.raise_for_status()
        task_id = res.json()["task"]

        while True:
            res = self.session.get(f"{self.url}/_tasks/{task_id}", timeout=self.timeout)
            res.raise_for_status()
            task = res.json()
            if task.get("completed"):
                if "error" in task:
                    raise RuntimeError(f"_update_by_query failed: {task['error']}")
                return task.get("response", {})
            status = task.get("task", {}).get("status", {})
            log.info(f"refill {events_index}: {status.get('updated', 0)} / {status.get('total', '?')} documents")
            time.sleep(poll_seconds)

    #the whole migration (steps 1-3). returns a short report
    def migrate_events_index(self, events_index: str) -> Dict[str, Any]:
        report: Dict[str, Any] = {"index": events_index}
        report["normalizer_added"] = self.add_events_normalizer(events_index)
        report["text_fields_given_lower"] = self.add_events_lower_fields(events_index)
        response = self.refill_events_index(events_index)
        report["documents_total"] = response.get("total")
        report["documents_updated"] = response.get("updated")
        report["failures"] = len(response.get("failures", []))
        report["took_ms"] = response.get("took")
        return report

    #append the alert in the list and flush when the list is full
    #doc_id = fixed document _id: an alert sent again overwrites itself in opensearch instead of being duplicated
    #returns the result of the automatic flush, or None when nothing was sent
    def buffer_alert(self, alert_dict: Dict[str, Any], batch_size: int = 100, doc_id: Optional[str] = None) -> Optional[FlushResult]:
        should_flush = False
        #protect buffer writes and length check across concurrent threads
        with self._buffer_lock:
            self.buffer.append((doc_id, alert_dict))
            if len(self.buffer) >= batch_size:
                should_flush = True

        if should_flush:
            return self.flush()
        return None

    #puts alerts that were not delivered back at the front of the buffer (keeps their order)
    def _requeue(self, entries: List[Tuple[Optional[str], Dict[str, Any]]]) -> None:
        with self._buffer_lock:
            self.buffer[0:0] = entries

    #drops the buffered alerts, for a caller that will produce them again (a time window that is processed again)
    def discard_buffer(self) -> int:
        with self._buffer_lock:
            n = len(self.buffer)
            self.buffer.clear()
        return n

    #sends the buffered alerts through _bulk.
    #the batch is taken out of the buffer while the request runs (so network i/o doesn't block other threads), but an alert
    #is only dropped once opensearch answered for it: on a network error, an http error or a transient per-document error
    #(429 / 5xx) it goes back into the buffer and the next flush sends it again
    def flush(self) -> FlushResult:
        with self._buffer_lock:
            #empty buffer
            if not self.buffer:
                return FlushResult()
            batch = list(self.buffer)
            self.buffer.clear()

        #build the NDJSON body --> doing this because _bulk doen't accept a normal JSON
        lines: List[bytes] = []
        for doc_id, alert in batch:
            action: Dict[str, Any] = {"_index": self.index_name}
            if doc_id:
                action["_id"] = doc_id
            lines.append(orjson.dumps({"index": action}))
            lines.append(orjson.dumps(alert))

        #adds \newline between lines and at the end of request you need to add the newline, otherwise _bulk rejects the request
        bulk_data = b"\n".join(lines) + b"\n"

        #we send the request
        count = len(batch)
        try:
            #we overwrite the ({"Content-Type": "application/json"})
            res = self.session.post(f"{self.url}/_bulk", data=bulk_data, headers={"Content-Type": "application/x-ndjson"}, timeout=self.timeout,)
        except requests.RequestException as e:
            log.error(f"flush: network error, {count} alerts kept for the next flush: {e}")
            self._requeue(batch)
            return FlushResult(pending=count)

        if res.status_code != 200:
            log.error(f"flush: _bulk returned http {res.status_code}, {count} alerts kept for the next flush: {res.text[:300]}")
            self._requeue(batch)
            return FlushResult(pending=count)

        try:
            items = res.json().get("items", [])
        except ValueError:
            log.error(f"flush: unreadable _bulk response, {count} alerts kept for the next flush")
            self._requeue(batch)
            return FlushResult(pending=count)

        #_bulk returns HTTP 200 even if some documents failed. 200 means only that the request was processed
        #the result of every document is in "items", in the order of the request
        retry: List[Tuple[Optional[str], Dict[str, Any]]] = []
        rejected = 0
        first_retry_error = first_rejected_error = None
        for entry, item in zip(batch, items):
            result = next(iter(item.values()), {}) if isinstance(item, dict) else {}
            error = result.get("error")
            if not error:
                continue
            status = int(result.get("status") or 0)
            if status == 429 or status >= 500:
                retry.append(entry)
                first_retry_error = first_retry_error or error
            else:
                rejected += 1
                first_rejected_error = first_rejected_error or error
        #documents without an answer: their state is unknown, they are sent again
        retry.extend(batch[len(items):])

        if rejected:
            log.error(f"flush: {rejected}/{count} alerts rejected by opensearch and dropped (they are only in the local alerts file). "
                      f"first error: {first_rejected_error}")
        if retry:
            log.warning(f"flush: {len(retry)}/{count} alerts failed temporarily, kept for the next flush. first error: {first_retry_error}")
            self._requeue(retry)

        return FlushResult(sent=count - rejected - len(retry), rejected=rejected, pending=len(retry))

    def query_events(self, index_pattern: str="winlogbeat-*", query: Optional[Dict[str, Any]] = None, size: int = 500,
                     num_slices: int = 2, max_workers: Optional[int] = None, keep_alive: str = "2m",) -> Iterator[Dict[str, Any]]:
        pit_id = self.open_pit(index_pattern, keep_alive=keep_alive)
        if not pit_id:
            log.error(f"Could not open PIT for {index_pattern}")
            return

        search_query = query or {"match_all": {}}

        #the reason i i have chosen to use a queue instead of a dedicated broker like Redis or rabbitmq is because i still have a local dataset (my data isn't coming from more agents)
        #and a queue guarantees me a minimal latency     
        out_queue: queue.Queue = queue.Queue(maxsize=size*num_slices*2)
        sentinel = object()

        #produces --> every thread request from opensearch pages and puts the documentsin the queue
        def _fetch_slice(slice_id: int):
            search_after = None

            try:
                while True:
                    body = {
                        "size": size,
                        "query": search_query,
                        "pit": {"id": pit_id, "keep_alive": keep_alive},
                        "sort": [{"_id": "asc"}],
                    }

                    #if we have more slices
                    if num_slices > 1:
                        body["slice"] = {"id": slice_id, "max": num_slices}

                    #if we have only one slice
                    if search_after is not None:
                        body["search_after"] = search_after
    
                    res = self.session.post(f"{self.url}/_search", data=orjson.dumps(body), timeout=60)
    
                    if res.status_code != 200:
                        log.error(f"slice {slice_id}: {res.status_code} - {res.text}")
                        break

                    hits = res.json()["hits"]["hits"]
                    if not hits:
                        break
    
                    for hit in hits:
                        out_queue.put(hit["_source"])
    
                    search_after = hits[-1]["sort"]
            except requests.RequestException as e:
                log.error(f"slice {slice_id}: {e}")
            except Exception as e:
                log.exception(f"_fetch_slice unknown exception: {e}")
            finally:
                out_queue.put(sentinel)

        #the orchestrator --> 
        executor = ThreadPoolExecutor(max_workers=max_workers or num_slices)
        try:
            for sid in range(num_slices):
                executor.submit(_fetch_slice, sid)

            done = 0
            while done < num_slices:
                item = out_queue.get()

                if item is sentinel:
                    done += 1
                else:
                    yield item
        finally:
            executor.shutdown(wait=True)
            self.close_pit(pit_id)

    #POST /{index}/_search
    #sends the generated query and receives hits(for atomic rules) and aggregations(for correlation rules)
    def search(self, index_name: str, query_body: Dict[str, Any]) -> Dict[str, Any]:
        url = f"{self.url}/{index_name}/_search"
        try:
            #load to send the request 
            res = self.session.post(url, data=orjson.dumps(query_body), timeout=self.timeout)
        except requests.RequestException as e:
            raise RuntimeError(f"network error on {index_name}: {e}") from e

        if res.status_code == 200:
            return res.json()

        #server respondedm but with an error code (like 400, 404)
        #truncate verbose opensearch shard/parsing error payloads in logs
        err_preview = res.text[:300]
        log.error(f"Search failed on {index_name} (HTTP {res.status_code}): {err_preview}")
        raise RuntimeError(f"opensearch returned http {res.status_code}: {err_preview}")

    #POST {self.url}/_bulk
    #loads through _bulk a local dataset file in event index in opensearch (windows-events for example)
    def ingest_file(self, index_name: str, file_path: Any, batch_size: int = 500) -> int:
        header = orjson.dumps({"index": {"_index": index_name}})
        lines: List[bytes] = []
        total = 0

        for event in read_events(file_path):
            lines.append(header)
            lines.append(orjson.dumps(event))

            # sends when we have a full batch
            if len(lines) >= batch_size * 2:
                bulk_data = b"\n".join(lines) + b"\n"
                self.session.post(f"{self.url}/_bulk", data=bulk_data, headers={"Content-Type": "application/x-ndjson"}, timeout=self.timeout)
                total += len(lines) // 2
                lines.clear()

        # sends the remaining content
        if lines:
            bulk_data = b"\n".join(lines) + b"\n"
            self.session.post(f"{self.url}/_bulk", data=bulk_data, headers={"Content-Type": "application/x-ndjson"}, timeout=self.timeout)
            total += len(lines) // 2
            lines.clear()

        return total
