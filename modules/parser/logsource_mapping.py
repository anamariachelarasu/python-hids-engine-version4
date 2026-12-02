from typing import Any, Dict, List, Optional, Set, Tuple
from sigma.rule import SigmaDetection, SigmaRule, SigmaLogSource
from sigma.pipelines.common import windows_logsource_mapping

SYSMON_CHANNEL = "Microsoft-Windows-Sysmon/Operational"
POWERSHELL_CHANNELS = ["Microsoft-Windows-PowerShell/Operational", "PowerShellCore/Operational"]

#if you want python to unpack your tuple into two separate arguments, use the * operator
def _sysmon(*event_ids: int) -> Dict[str, Any]:
    return {
        "channels": [SYSMON_CHANNEL],
        "event_ids": list(event_ids)
        }

#mapping between sigma categories and windows (channels, event_ids)
#the sysmon event ids are the ones of the official sysmon pipeline
#categories without a windows/sysmon event are not mapped on purpose --> an unmapped category gets no logsource filter instead of a guessed one
#more efficient to write it this way, instead of the old mapping where for every category had a dict written 
CATEGORY_MAPPING: Dict[str, Dict[str, Any]] = {
    "process_creation": {"channels": [SYSMON_CHANNEL, "Security"], "event_ids": [1, 4688]},
    "file_change": _sysmon(2),
    "network_connection": _sysmon(3),
    "sysmon_status": _sysmon(4, 16),
    "process_termination": _sysmon(5),
    "driver_load": _sysmon(6),
    "image_load": _sysmon(7),
    "create_remote_thread": _sysmon(8),
    "raw_access_thread": _sysmon(9),
    "process_access": _sysmon(10),
    "file_event": _sysmon(11),
    "registry_add": _sysmon(12),
    "registry_delete": _sysmon(12),
    "registry_set": _sysmon(13),
    "registry_rename": _sysmon(14),
    "registry_event": _sysmon(12, 13, 14),
    "create_stream_hash": _sysmon(15),
    "pipe_created": _sysmon(17, 18),
    "wmi_event": _sysmon(19, 20, 21),
    "dns_query": _sysmon(22),
    #23 = FileDelete (archived), 26 = FileDeleteDetected (logged only), same fields -> both are accepted
    "file_delete": _sysmon(23, 26),
    "clipboard_capture": _sysmon(24),
    "process_tampering": _sysmon(25),
    "file_delete_detected": _sysmon(26),
    "file_block_executable": _sysmon(27),
    "file_block_shredding": _sysmon(28),
    "file_executable_detected": _sysmon(29),
    "sysmon_error": _sysmon(255),
    "ps_module": {"channels": POWERSHELL_CHANNELS, "event_ids": [4103]},
    "ps_script": {"channels": POWERSHELL_CHANNELS, "event_ids": [4104]},
    "ps_classic_start": {"channels": ["Windows PowerShell"], "event_ids": [400]},
    "ps_classic_provider_start": {"channels": ["Windows PowerShell"], "event_ids": [600]},
}

#mapping for sigma service definitions to windows channels
#taken from pysigma so the channel names are not maintained by hand here
SERVICE_MAPPING: Dict[str, Dict[str, Any]] = {}

for svc, src in windows_logsource_mapping.items():
    if isinstance(src, list):
        channels_list = list(src)
    else:
        channels_list = [src]
        
    SERVICE_MAPPING[svc] = {"channels": channels_list}
    
#services that pysigma does not map
SERVICE_MAPPING.update({
    "directory_service": {"channels": ["Directory Service"]},
    "ntds": {"channels": ["Directory Service"]},
    "firewall": {"channels": ["Microsoft-Windows-Windows Firewall With Advanced Security/Firewall"]},
})

def _is_windows(logsource: Optional[SigmaLogSource]) -> bool:
    raw = getattr(logsource, "product", None)
    
    if raw:
        product_str = str(raw)
    else:
        product_str = ""
        
    normalized = product_str.lower().strip()
    is_windows = (normalized == "windows")
    return is_windows

def _norm(value: Any) -> Optional[str]:
    if value:
        return str(value).lower().strip() 
    else:
        return None

#channels / event ids implied ONLY by the logsource of the rule (category or service), used to restrict the query
#to the events the rule was written for. explicit EventID / Channel conditions of the detection are already in the query.
#an unmapped logsource returns ([], []) -> no filter, the rule is not restricted on a guess
def logsource_filter(logsource: Optional[SigmaLogSource]) -> Tuple[List[str], List[int]]:
    if not _is_windows(logsource):
        return [], []
    cat = _norm(getattr(logsource, "category", None))
    svc = _norm(getattr(logsource, "service", None))

    if cat and cat in CATEGORY_MAPPING:
        entry = CATEGORY_MAPPING[cat]
        return list(entry["channels"]), list(entry["event_ids"])
    if svc and svc in SERVICE_MAPPING:
        return list(SERVICE_MAPPING[svc]["channels"]), []
    return [], []

def extract_target_metadata(rule: SigmaRule) -> Dict[str, Any]:
    #extract target channels, event ids and classification source from any sigma rule
    #using set() to avoid duplicates
    detection_eids: Set[int] = set()
    detection_channels: Set[str] = set()

    def walk_detection(det: Any) -> None:
        #recursively traverse detection tree to collect explicit event ids and channels
        for item in getattr(det, "detection_items", []):
            if isinstance(item, SigmaDetection):
                walk_detection(item)
            elif hasattr(item, "field") and item.field is not None:
                field_lower = str(item.field).lower()
                if isinstance(item.value, list):
                    vals = item.value
                else:
                    vals = [item.value]

                if field_lower in ("eventid", "event_id", "winlog.event_id"):
                    for v in vals:
                        try:
                            detection_eids.add(int(str(v).strip()))
                        except (ValueError, TypeError):
                            pass
                elif field_lower in ("channel", "winlog.channel"):
                    for v in vals:
                        if v is not None:
                            detection_channels.add(str(v).strip())

    #inspect positive detection selections, skipping filters and exclusions
    if hasattr(rule, "detection") and hasattr(rule.detection, "detections"):
        for name, det in rule.detection.detections.items():
            if name.lower().startswith(("filter", "exclu")):
                continue
            walk_detection(det)

    svc = _norm(getattr(rule.logsource, "service", None))
    cat = _norm(getattr(rule.logsource, "category", None))

    #the windows channel tables apply only to windows rules
    is_windows = _is_windows(rule.logsource)
    cat_mapped = is_windows and cat in CATEGORY_MAPPING
    svc_mapped = is_windows and svc in SERVICE_MAPPING

    #combine explicit detection channels with channels inferred from category and service
    inferred_channels: Set[str] = set(detection_channels)
    if cat_mapped:
        inferred_channels.update(CATEGORY_MAPPING[cat]["channels"])
    if svc_mapped:
        inferred_channels.update(SERVICE_MAPPING[svc]["channels"])

    #priority 1: eventid explicitly defined in positive detection selections
    if detection_eids:
        return {
            "logsource_category": cat,
            "logsource_service": svc,
            "target_channels": sorted(inferred_channels),
            "target_event_ids": sorted(detection_eids),
            "target_source": "detection",
        }

    #priority 2: mapped logsource category
    if cat_mapped:
        cat_entry = CATEGORY_MAPPING[cat]
        channels = sorted(inferred_channels or set(cat_entry["channels"]))
        return {
            "logsource_category": cat,
            "logsource_service": svc,
            "target_channels": channels,
            "target_event_ids": sorted(cat_entry["event_ids"]),
            "target_source": "logsource",
        }

    #priority 3: mapped logsource service (any EventID in those channels)
    if svc_mapped:
        svc_entry = SERVICE_MAPPING[svc]
        channels = sorted(inferred_channels or set(svc_entry["channels"]))
        return {
            "logsource_category": cat,
            "logsource_service": svc,
            "target_channels": channels,
            "target_event_ids": [],
            "target_source": "service",
        }

    #generic logsource
    return {
        "logsource_category": cat,
        "logsource_service": svc,
        "target_channels": sorted(inferred_channels),
        "target_event_ids": [],
        "target_source": "unknown",
    }
