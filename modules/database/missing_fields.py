import json, collections, re, sqlite3, sys

dataset = sys.argv[1] if len(sys.argv) > 1 else "data/events/brute_force.jsonl"
per = collections.defaultdict(list)
for line in open(dataset, encoding="utf-8"):
    try:
        o = json.loads(line)
    except Exception:
        continue
    if isinstance(o, dict):
        per[(o.get("Channel"), o.get("EventID"))].append(o)

FIELD_RE = re.compile(r"(?<![\w.\\])([A-Za-z_][\w.]*):")
EXISTS_RE = re.compile(r"_exists_:([\w.]+)")
PREFIX_RE = re.compile(r"^Channel:\([^)]*\)( AND EventID:\([^)]*\))? AND ")

c = sqlite3.connect("data/rules.db")
rules = []
for t, q, ch, eids, src in c.execute(
        "select title, lucene_query, target_channels, target_event_ids, target_source "
        "from rules where schema='native' and rule_type='atomic'"):
    ch = [x.lower() for x in json.loads(ch or "[]")]
    eids = json.loads(eids or "[]")
    body = PREFIX_RE.sub("", q or "")
    body = re.sub(r'"[^"]*"', '""', body)
    fields = set(FIELD_RE.findall(body)) | set(EXISTS_RE.findall(body))
    fields -= {"EventID", "Channel", "_exists_", "Provider_Name"}
    rules.append((t, ch, eids, src, fields))

print(f"{'event type':<52}{'rules':>6}  missing fields (rules needing them)")
for k in sorted(per, key=lambda k: -len(per[k])):
    chan, eid = k
    evs = per[k]
    keys = {f for e in evs for f in e}
    msgs = " ".join(e.get("Message", "") for e in evs[:50])
    hit = [r for r in rules if r[3] != "unknown" and (not r[1] or str(chan).lower() in r[1]) and (not r[2] or eid in r[2])]
    if not hit:
        continue
    miss = collections.Counter(f for r in hit for f in r[4] if f not in keys)
    if not miss:
        print(f"{str(k):<52}{len(hit):>6}  (all fields present)")
        continue
    parts = []
    for f, n in miss.most_common(8):
        star = "*" if re.search(re.escape(f) + r"\s*[=:]", msgs, re.I) else ""
        parts.append(f"{f}({n}){star}")
    print(f"{str(k):<52}{len(hit):>6}  {', '.join(parts)}")
print("\n* = the field name appears in Message as 'name=' or 'name:'")
