import sys
from pathlib import Path
import json

from modules.opensearch.opensearch import OpenSearchConnector


def read_events(path: Path):
    if not path.exists():
        raise FileNotFoundError(f"File not found: {path}")

    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            event = json.loads(line)

            # ECS mapping fix: convert string host to object if needed
            if isinstance(event.get("host"), str):
                event["host"] = {"name": event["host"]}

            yield event


def main():
    loader = OpenSearchConnector(url="http://localhost:9200", index_name="winlogbeat-test-bruteforce")

    if not loader.ping():
        print("[!] OpenSearch is not responding at http://localhost:9200. Check Docker container!")
        sys.exit(1)

    loader.init_index()

    # Default events path or CLI argument
    if len(sys.argv) > 1:
        events_path = Path(sys.argv[1])
    else:
        events_path = Path(__file__).resolve().parents[2] / "data" / "events" / "brute_force.jsonl"

    print(f"Reading events from: {events_path}")

    total = sum(loader.buffer_alert(ev, batch_size=500) for ev in read_events(events_path))
    total += loader.flush()

    print(f"Total documents indexed: {total}")


if __name__ == "__main__":
    main()