#adds the ".lower" subfields to an events index that was created before its index template (case-insensitive grouping, step 4).
#the events are not deleted or copied: the index is migrated in place (see OpenSearchConnector.migrate_events_index).
#the engine must not run during the migration: the index is closed for a few seconds while the normalizer is added.
#
#usage (from the project folder):
#   python -m modules.opensearch.migrate_events_index windows-events
import sys

from modules.opensearch.opensearch import OpenSearchConnector
from modules.parser.config import load_config


def main(events_index: str) -> int:
    cfg = load_config()
    connector = OpenSearchConnector(url=cfg.url, index_name=cfg.alerts_index, username=cfg.username,
                                    password=cfg.password, bearer_token=cfg.bearer_token)
    try:
        if not connector.ping():
            print("opensearch does not respond")
            return 1

        state = connector.events_index_has_lower_fields(events_index)
        if state is None:
            print(f"{events_index} does not exist: nothing to migrate (a new index gets .lower from its template)")
            return 0

        #the template too, so that an index created again later under the same name gets .lower from the start
        connector.init_events_template(events_index)

        report = connector.migrate_events_index(events_index)
        print(report)
        return 0 if report["failures"] == 0 else 1
    finally:
        connector.session.close()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("usage: python -m modules.opensearch.migrate_events_index <events index>")
        sys.exit(2)
    sys.exit(main(sys.argv[1]))
