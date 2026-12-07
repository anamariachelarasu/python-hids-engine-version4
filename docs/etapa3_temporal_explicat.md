# Etapa 3: evaluarea regulilor `temporal` la rulare

Documentul explică fișierul nou [`modules/parser/temporal.py`](../modules/parser/temporal.py). Pentru plan, chei de identitate și aliases, vezi [corelatii_explicat.md](corelatii_explicat.md) (etapele 1 și 2).

**Ce face etapa 3.** Primește o regulă `temporal` din `rules.db` (cu planul ei) și o fereastră a scheduler-ului, și întoarce alertele. Regulile referențiate trebuie să fie **atomice**.

**Ce nu face încă:**
- regulile referențiate care sunt corelații (chaining) vin în etapa 4;
- legarea în `main.py` (`run_window`: lansare, cooldown, `failures`) vine în etapa 5. Până atunci, `main.py` nu apelează codul nou.

> **Notă după etapa 4.** Documentul descrie codul așa cum era la sfârșitul etapei 3. În etapa 4:
> - `ref_groups` și `temporal_matches` au primit un parametru nou, `step_seconds`;
> - în locul lui `NotImplementedError`, o corelație referențiată e acum evaluată;
> - construirea cererii a fost împărțită în funcții mici, iar cererea trimisă a rămas identică.
>
> Detalii în [etapa4_chaining_explicat.md](etapa4_chaining_explicat.md#3-ce-s-a-schimbat-în-codul-din-etapa-3).

Toate valorile din secțiunile 2 și 3 sunt **reale**: au fost copiate din rularea codului pe exemplul din secțiunea 2, cu un OpenSearch simulat (FakeOS).

Cuprins:

1. [Teoria](#1-teoria)
2. [Exemplul](#2-exemplul)
3. [Codul, pas cu pas](#3-codul-pas-cu-pas)
4. [Cum a fost testat](#4-cum-a-fost-testat)
5. [Ce urmează](#5-ce-urmează)

---

## 1. Teoria

### 1.1 Ce trebuie calculat

O regulă `temporal` se declanșează pentru un **grup** (de exemplu utilizatorul `admin` pe calculatorul `DC01`) când **cel puțin N reguli diferite** dintre cele referențiate au avut evenimente pentru acel grup în fereastra de timp. Se numără **reguli**, nu evenimente.

### 1.2 Fereastra de evaluare

Scheduler-ul rulează la fiecare `interval` secunde (implicit 60) pe o fereastră `[start, end)`. O corelație are un `timespan` (aici 10 minute), deci trebuie să privească mai departe în trecut decât fereastra scheduler-ului:

```
L = max(timespan-ul regulii, lungimea ferestrei scheduler-ului)
fereastra de evaluare = [end - L, end)
```

E aceeași regulă ca la `event_count` (funcția `loopback_seconds` din `main.py`). Exemplu, cu fereastra scheduler-ului `[10:09, 10:10)` și `timespan` 10 minute:

```
10:00                                                          10:09     10:10
  |--------------------------------------------------------------|---------|
  [=================== fereastra de evaluare, L = 600 s ===================)
                                                                 [scheduler)
```

Notația `[a, b)` înseamnă „de la `a` inclusiv până la `b` exclusiv”. Un eveniment de la exact 10:10 aparține ferestrei următoare.

Ferestrele de evaluare ale tick-urilor consecutive **se suprapun**: la tick-ul următor, `[10:01, 10:11)` conține aproape aceleași evenimente. Același grup se va potrivi deci mai multe tick-uri la rând. Repetițiile vor fi oprite de cooldown-ul din `run_window`, exact ca la `event_count`, în etapa 5.

### 1.3 De ce câte o interogare pentru fiecare regulă, plus un join în Python

OpenSearch nu poate uni (`join`) rezultatele a două interogări diferite. Fiecare regulă referențiată are însă propriul query și **propriile câmpuri** de grupare: utilizatorul e în `TargetUserName` la logon-ul eșuat și în `SubjectUserName` la cel reușit (prin alias). De aceea munca se împarte în trei pași:

1. **Sub-interogări.** Pentru fiecare regulă referențiată se întreabă OpenSearch: „ce grupuri au evenimente ale acestei reguli în `[end - L, end)`?”. Cererea folosește query-ul Lucene al regulii, plus filtrul de timp, plus o agregare după câmpurile **acelei** reguli.
2. **Join, în Python.** Grupurile tuturor regulilor se pun împreună după **cheie**: valorile câmpurilor de grupare, de exemplu `("admin", "dc01")`. Pentru fiecare cheie se notează ce reguli au avut-o.
3. **Condiția.** Pentru fiecare cheie se numără regulile distincte și se aplică condiția din plan (de exemplu `gte 2`).

### 1.4 Agregarea compusă (`composite`) și paginarea

`event_count` folosește `terms` / `multi_terms`. Acestea întorc doar **primele N grupuri** (cele cu cele mai multe evenimente), ceea ce e suficient pentru un prag. Pentru join e nevoie de **toate** grupurile: dacă grupul `(admin, DC01)` ar lipsi din lista unei reguli, regula aceea n-ar fi numărată și alerta s-ar pierde.

Agregarea **compusă** (`composite`) întoarce toate grupurile, **pagină cu pagină**:

```
cererea 1:  composite {size: 1000, sources: [...]}                      -> pagina 1 + after_key
cererea 2:  composite {size: 1000, sources: [...], after: <after_key>}  -> pagina 2 + after_key
...
cererea n:  ...                                                         -> pagină goală = gata
```

`after_key` e cheia ultimului grup din pagină („continuă de după acesta”). Grupurile vin sortate după cheie.

### 1.5 Normalizarea cheii

Același utilizator poate apărea scris `Admin` într-un eveniment și `admin` în altul, iar același calculator `DC01` și `dc01`. Numele Windows nu țin cont de litere mari sau mici. De aceea join-ul compară valorile **cu litere mici și fără spații la capete**:

```
["Admin ", "DC01"]  ->  ("admin", "dc01")
```

Alerta arată însă valorile **așa cum au fost scrise** în evenimente. Se iau de la prima regulă (în ordinea din plan) care are grupul.

### 1.6 Totul sau nimic

Dacă o sub-interogare eșuează (eroare OpenSearch sau prea multe grupuri), regula **nu e evaluată deloc** pentru fereastra respectivă și se ridică o excepție. Un join cu o parte lipsă ar fi greșit:

- cu `gte 2`, lipsa unei reguli ar ascunde alerte reale;
- cu o condiție ca `lt 2` („cel mult o regulă”), lipsa unei reguli ar produce alerte false.

Excepția va fi trecută în `failures` de `run_window` (etapa 5), ca la orice regulă care eșuează.

---

## 2. Exemplul

### 2.1 Regulile

Regulile atomice sunt aceleași ca în etapa 2:
- `failed_logon`: EventID 4625, `id ...0001`;
- `success_logon`: EventID 4624, `id ...0002`.

Corelația nouă, `rules/correlation/fail_and_success.yml`, referențiază **doar reguli atomice**:

```yaml
title: Failed and successful logon
name: fail_and_success
correlation:
  type: temporal
  rules:
    - failed_logon
    - success_logon
  group-by:
    - user
    - Hostname
  timespan: 10m
  aliases:
    user:
      failed_logon: TargetUserName
      success_logon: SubjectUserName
level: high
```

Planul produs de importul din etapa 2 (valoare reală):

```json
{
  "v": 1, "type": "temporal", "rule_id": "Failed and successful logon",
  "group_by": ["user", "Hostname"], "lookback": 600,
  "condition": {"op": "gte", "count": 2}, "generate": false,
  "refs": [
    {"kind": "atomic", "rule_id": "0d8e1f1c-0000-4000-8000-000000000001",
     "query": "Channel:(\"Security\") AND (EventID:4625)",
     "fields": ["TargetUserName.keyword", "Hostname.keyword"], "source_fields": ["TargetUserName", "Hostname"]},
    {"kind": "atomic", "rule_id": "0d8e1f1c-0000-4000-8000-000000000002",
     "query": "Channel:(\"Security\") AND (EventID:4624)",
     "fields": ["SubjectUserName.keyword", "Hostname.keyword"], "source_fields": ["SubjectUserName", "Hostname"]}
  ]
}
```

### 2.2 Evenimentele

În indexul simulat sunt 8 evenimente, toate pe 1 ianuarie 2026:

| # | Regula care îl prinde | `@timestamp` | Utilizator | `Hostname` | În `[10:00, 10:10)`? | Cheia normalizată |
|---|---|---|---|---|---|---|
| 1 | failed_logon (4625) | 10:01 | `TargetUserName` = admin | DC01 | da | `("admin", "dc01")` |
| 2 | failed_logon | 10:02 | admin | DC01 | da | `("admin", "dc01")` |
| 3 | failed_logon | 10:03 | admin | DC01 | da | `("admin", "dc01")` |
| 4 | failed_logon | 10:04 | bob | DC01 | da | `("bob", "dc01")` |
| 5 | failed_logon | 10:06 | **lipsește** | DC01 | da | niciuna: fără valoare nu intră în niciun grup |
| 6 | success_logon (4624) | **09:55** | `SubjectUserName` = carol | WS02 | **nu** | ignorat |
| 7 | success_logon | 10:05 | **Admin** | **dc01** | da | `("admin", "dc01")` |
| 8 | success_logon | 10:07 | dave | WS02 | da | `("dave", "ws02")` |

Fereastra scheduler-ului e `[10:09, 10:10)`, deci fereastra de evaluare e `[10:00, 10:10)`.

### 2.3 Rezultatul

| Cheia | `failed_logon` | `success_logon` | Reguli distincte | `gte 2`? |
|---|---|---|---|---|
| `("admin", "dc01")` | 3 evenimente | 1 eveniment | 2 | **alertă** |
| `("bob", "dc01")` | 1 | — | 1 | nu |
| `("dave", "ws02")` | — | 1 | 1 | nu |

Evenimentul 7 e scris `Admin` / `dc01`, dar se unește cu evenimentele 1–3 (`admin` / `DC01`) datorită normalizării.

Alerta reală, adică ce va ajunge în OpenSearch:

```json
{
  "alert_type": "correlation",
  "rule_title": "Failed and successful logon",
  "event_count": 4,
  "rule_id": "Failed and successful logon",
  "rule_level": "high",
  "source_path": "...\\rules\\correlation\\fail_and_success.yml",
  "@timestamp": "2026-01-01T10:10:00.000Z",
  "hostname": "DC01",
  "time_window_start": "2026-01-01T10:00:00.000Z",
  "time_window_end": "2026-01-01T10:10:00.000Z",
  "group_key": {"user": "admin", "Hostname": "DC01"},
  "summary_data": {
    "correlation_type": "temporal",
    "condition": "gte 2",
    "rules_matched": 2,
    "rules_total": 2,
    "matched_rules": [
      {"rule_id": "0d8e1f1c-0000-4000-8000-000000000001", "event_count": 3,
       "first_seen": "2026-01-01T10:01:00.000Z", "last_seen": "2026-01-01T10:03:00.000Z"},
      {"rule_id": "0d8e1f1c-0000-4000-8000-000000000002", "event_count": 1,
       "first_seen": "2026-01-01T10:05:00.000Z", "last_seen": "2026-01-01T10:05:00.000Z"}
    ],
    "first_seen": "2026-01-01T10:01:00.000Z",
    "last_seen": "2026-01-01T10:05:00.000Z"
  }
}
```

---

## 3. Codul, pas cu pas

### 3.0 Privire de ansamblu

```
evaluate_temporal(os_connector, events_index, rule, window)          -> List[Alert]
 ├─ verifică planul (tip temporal, fără skip_reason)
 ├─ evaluation_window(plan, window)                                   -> [end - L, end)
 ├─ temporal_matches(os_connector, events_index, plan, eval_window)
 │    ├─ pasul 1: pentru fiecare ref din plan:
 │    │     ref_groups(...)
 │    │       └─ atomic_ref_groups(...)          (o cerere OpenSearch pentru fiecare pagină)
 │    │            ├─ atomic_ref_query(...)      -> corpul cererii
 │    │            └─ add_bucket(...)            -> adaugă un grup din răspuns
 │    ├─ pasul 2: join_ref_groups(plan, all_ref_groups)
 │    └─ pasul 3: condition_is_met(op, reguli potrivite, count)
 └─ pentru fiecare grup care a trecut condiția:
      temporal_alert(rule, plan, group, eval_window)                  -> Alert
```

**Tipuri noi folosite în această etapă:**

| Tip | Ce e | Exemplu de valoare |
|---|---|---|
| `datetime` | un moment în timp, cu fus orar | `datetime.datetime(2026, 1, 1, 10, 1, tzinfo=datetime.timezone.utc)` = 1 ianuarie 2026, 10:01 UTC |
| `timedelta` | o durată | `timedelta(seconds=600)` = 10 minute |
| `Tuple[str, datetime, datetime]` | fereastra: (câmpul de timp, început, sfârșit) | `("@timestamp", <10:09>, <10:10>)` |
| `Tuple[str, ...]` | tuplu de **orice lungime**, cu elemente `str` (`...` înseamnă „oricâte”) | `("admin", "dc01")`, `("4625",)`, `()` |
| `Dict[Tuple[str, ...], Dict[str, Any]]` | dicționar cu chei tupluri | `{("admin", "dc01"): {"values": [...], "count": 3, ...}}` |
| `List[Alert]` | listă de obiecte `Alert` | `[Alert(rule_title="Failed and successful logon", ...)]` |

**De ce cheia e un tuplu, nu o listă.** Cheia unui dicționar nu are voie să se schimbe după ce a fost pusă în dicționar. O listă se poate modifica (`lista.append(...)`), deci Python nu o acceptă drept cheie. Un tuplu nu se poate modifica, deci e acceptat. `tuple(parts)` transformă lista `parts` în tuplu.

**`()` și `("4625",)`.** `()` e tuplul gol, folosit drept cheie când regula nu are `group-by`. Un tuplu cu un singur element se scrie cu virgulă la final: `("4625",)`. Fără virgulă, `("4625")` ar fi doar textul `"4625"` între paranteze.

### 3.1 Constantele

| Nume | Valoare | Rol |
|---|---|---|
| `COMPOSITE_PAGE_SIZE` | `1000` | câte grupuri cere o pagină |
| `MAX_COMPOSITE_PAGES` | `100` | câte pagini cel mult pentru o regulă referențiată, adică 100 000 de grupuri |

Peste această limită, regula eșuează cu mesajul `"... groups in the window, the group-by is too wide"`. Un `group-by` cu atâtea grupuri e aproape sigur greșit, de exemplu după un câmp diferit la fiecare eveniment. Un join pe o listă tăiată ar fi incorect.

### 3.2 Funcțiile pentru timp

**`to_iso(ts)`:** `datetime` → text ISO cu milisecunde. Exemplu: `datetime(2026,1,1,10,0, utc)` → `"2026-01-01T10:00:00.000Z"`. E același format ca `main.to_iso`. Funcția e copiată, nu importată, pentru că `main.py` va importa `temporal.py` în etapa 5, iar două module care se importă unul pe altul (import circular) dau eroare.

**`lookback_seconds_of(plan, window)`:** `int`. Pentru exemplul nostru:

```
window           = ("@timestamp", datetime(2026,1,1,10,9, utc), datetime(2026,1,1,10,10, utc))
scheduler_seconds = 60       (10:10 - 10:09)
plan_seconds      = 600      (plan["lookback"])
rezultat          = 600      (cel mai mare dintre ele)
```

Cu `{"lookback": 30}`, rezultatul ar fi 60: fereastra de evaluare nu e niciodată mai scurtă decât cea a scheduler-ului.

**`evaluation_window(plan, window)`** întoarce fereastra în **aceeași formă** ca a scheduler-ului:

```
("@timestamp", datetime(2026, 1, 1, 10, 0, utc), datetime(2026, 1, 1, 10, 10, utc))
```

**`time_value(aggregation_result)`.** OpenSearch întoarce rezultatul unui `min` / `max` pe un câmp de dată ca **milisecunde de la 1 ianuarie 1970 UTC** („epoch milliseconds”):

```
time_value({"value": 1767261660000.0})  ->  datetime(2026, 1, 1, 10, 1, utc)       (10:01)
time_value({"value": None})             ->  None                                    (grup fără timp)
```

Conversia e `datetime.fromtimestamp(value / 1000, tz=timezone.utc)`: împărțirea la 1000 transformă milisecundele în secunde.

**`earlier(a, b)` și `later(a, b)`** întorc cel mai devreme, respectiv cel mai târziu, dintre două momente. `None` înseamnă „fără valoare” și e ignorat:

```
earlier(None, 10:01)   ->  10:01
later(10:01, 10:05)    ->  10:05
```

### 3.3 `atomic_ref_query(ref, eval_window, after_key=None)`: cererea către OpenSearch

**Primește:**
- `ref`: o intrare din `plan["refs"]`, adică un dicționar;
- `eval_window`: fereastra de evaluare;
- `after_key`: `None` la prima pagină, apoi `after_key`-ul răspunsului anterior.

**Întoarce:** corpul cererii, `Dict[str, Any]`.

Cererea reală pentru prima regulă (`failed_logon`), pagina 1:

```json
{
  "size": 0,
  "query": {"bool": {"filter": [
    {"query_string": {"query": "Channel:(\"Security\") AND (EventID:4625)",
                      "analyze_wildcard": true, "default_operator": "AND"}},
    {"range": {"@timestamp": {"gte": "2026-01-01T10:00:00.000Z", "lt": "2026-01-01T10:10:00.000Z"}}}
  ]}},
  "aggs": {"groups": {
    "composite": {
      "size": 1000,
      "sources": [
        {"f0": {"terms": {"field": "TargetUserName.keyword"}}},
        {"f1": {"terms": {"field": "Hostname.keyword"}}}
      ]
    },
    "aggs": {
      "first_seen": {"min": {"field": "@timestamp"}},
      "last_seen":  {"max": {"field": "@timestamp"}}
    }
  }}
}
```

| Parte | Ce face |
|---|---|
| `"size": 0` | nu cere evenimentele propriu-zise, doar agregarea |
| `query_string` | query-ul regulii, cu aceleași opțiuni ca regulile salvate (`analyze_wildcard`, `default_operator`) |
| `range` | doar evenimentele din `[10:00, 10:10)`: `gte` = mai mare sau egal, `lt` = mai mic strict |
| `composite.sources` | câte o sursă pentru fiecare câmp de grupare, în ordinea din `group_by`. Numele `f0`, `f1` sunt **pozițiile** câmpurilor (`f0` = primul câmp), ca să poată fi citite înapoi în ordinea corectă |
| `aggs` din interiorul `groups` | pentru fiecare grup: primul (`min`) și ultimul (`max`) eveniment |

`fields` vine din plan, deci alias-ul a fost deja aplicat la import. Pentru `success_logon`, prima sursă e `{"f0": {"terms": {"field": "SubjectUserName.keyword"}}}`.

La pagina 2 se adaugă doar `after` în `composite`:

```json
"composite": {"size": 1000, "sources": [...], "after": {"f0": "bob", "f1": "DC01"}}
```

Fără `group-by` (`fields == []`), cererea nu mai are `composite`. Primește în schimb `"track_total_hits": true`, ca OpenSearch să numere exact evenimentele, iar `aggs` conține direct `first_seen` / `last_seen` (detalii în secțiunea 3.11).

### 3.4 `normalized_key(values)`

**Primește** `List[Any]`, valorile unui grup. **Întoarce** `Tuple[str, ...]`, cheia folosită la join:

```
normalized_key(["Admin ", "DC01"])  ->  ("admin", "dc01")
normalized_key([4625])              ->  ("4625",)        (un număr devine text)
```

Folosește funcția `normalize` din `correlation_plan.py` (`str(value).strip().lower()`), aceeași din etapa 2.

### 3.5 `add_bucket(groups, values, doc_count, first_seen, last_seen)`

Adaugă un grup din răspunsul OpenSearch (un „bucket”) la dicționarul `groups` al unei reguli. **Nu întoarce nimic** (`-> None`): **modifică** dicționarul primit, care e același obiect cu cel din funcția care a apelat-o.

```
dacă cheia nu există încă:   groups[cheie] = {"values": values, "count": 0, "first_seen": None, "last_seen": None}
apoi:                        count = count + doc_count
                             first_seen = cel mai devreme dintre ele
                             last_seen  = cel mai târziu dintre ele
```

**De ce „adaugă”, nu „pune”.** În aceeași regulă pot apărea două bucket-uri cu aceeași cheie normalizată, de exemplu `ADMIN` și `admin`: pentru OpenSearch sunt valori diferite. Testul (secțiunea 4) verifică exact acest caz: rezultă **un singur** grup, cu evenimentele adunate (3 + 1 = 4). Grupul păstrează valorile primului bucket. OpenSearch sortează literele mari înaintea celor mici, deci primul e `ADMIN`.

### 3.6 `atomic_ref_groups(os_connector, events_index, ref, eval_window)`

**Întoarce** `Dict[Tuple[str, ...], Dict[str, Any]]`: toate grupurile care au evenimente ale **unei** reguli referențiate.

**Parcurgerea pentru `failed_logon`:**

```
after_key = None
pagina 0: cererea de la 3.3  ->  răspunsul 1
```

Răspunsul 1 (real):

```json
{
  "hits": {"total": {"value": 5, "relation": "eq"}, "hits": []},
  "aggregations": {"groups": {
    "buckets": [
      {"key": {"f0": "admin", "f1": "DC01"}, "doc_count": 3,
       "first_seen": {"value": 1767261660000.0}, "last_seen": {"value": 1767261780000.0}},
      {"key": {"f0": "bob", "f1": "DC01"}, "doc_count": 1,
       "first_seen": {"value": 1767261840000.0}, "last_seen": {"value": 1767261840000.0}}
    ],
    "after_key": {"f0": "bob", "f1": "DC01"}
  }}
}
```

`hits.total` e **5**, dar bucket-urile au împreună doar **4** evenimente (3 + 1). Evenimentul 5, de la 10:06, nu are `TargetUserName`, deci nu intră în niciun grup. O agregare compusă sare documentele fără valoare pentru o sursă, la fel ca `multi_terms` la `event_count`.

Pentru fiecare bucket:

```
bucket = {"key": {"f0": "admin", "f1": "DC01"}, "doc_count": 3, ...}
   values = [bucket["key"]["f0"], bucket["key"]["f1"]] = ["admin", "DC01"]
   add_bucket(groups, ["admin", "DC01"], 3, 10:01, 10:03)
bucket = {"key": {"f0": "bob", "f1": "DC01"}, ...}
   add_bucket(groups, ["bob", "DC01"], 1, 10:04, 10:04)
after_key = {"f0": "bob", "f1": "DC01"}   -> nu e None, iar pagina nu e goală, deci se continuă

pagina 1: aceeași cerere + "after": {"f0": "bob", "f1": "DC01"}  ->  "buckets": []  ->  pagină goală, return groups
```

**Rezultatul real pentru `failed_logon`:**

```
{
  ("admin", "dc01"): {"values": ["admin", "DC01"], "count": 3,
                      "first_seen": datetime(2026,1,1,10,1, utc), "last_seen": datetime(2026,1,1,10,3, utc)},
  ("bob", "dc01"):   {"values": ["bob", "DC01"],   "count": 1,
                      "first_seen": datetime(2026,1,1,10,4, utc), "last_seen": datetime(2026,1,1,10,4, utc)}
}
```

**Rezultatul real pentru `success_logon`.** Evenimentul `carol` de la 09:55 a fost exclus deja de filtrul `range`.

```
{
  ("admin", "dc01"): {"values": ["Admin", "dc01"], "count": 1,
                      "first_seen": datetime(2026,1,1,10,5, utc), "last_seen": datetime(2026,1,1,10,5, utc)},
  ("dave", "ws02"):  {"values": ["dave", "WS02"],  "count": 1,
                      "first_seen": datetime(2026,1,1,10,7, utc), "last_seen": datetime(2026,1,1,10,7, utc)}
}
```

Cheia `("admin", "dc01")` e **aceeași** în ambele rezultate, deși valorile scrise diferă (`admin`/`DC01` și `Admin`/`dc01`). Pe această potrivire se bazează join-ul.

**Câte cereri:** 2 pentru fiecare regulă (pagina cu grupuri și pagina goală), adică **4** în total. Pagina goală costă o cerere în plus, dar e metoda documentată de OpenSearch pentru a ști sigur că nu mai sunt grupuri.

**Bucla `for page_number in range(MAX_COMPOSITE_PAGES)`** se oprește în două feluri:
- `return groups` **în interiorul** buclei, când pagina e goală. `return` iese imediat din funcție, deci și din buclă;
- buclă terminată fără `return`, adică s-au cerut 100 de pagini și tot mai sunt grupuri: `raise RuntimeError(...)`.

### 3.7 `ref_groups(os_connector, events_index, ref, eval_window)`

Alege funcția potrivită după `ref["kind"]`:
- `"atomic"` → `atomic_ref_groups`;
- orice altceva (o corelație) → `raise NotImplementedError("chained correlation Many failed logons is not evaluated yet")`.

`NotImplementedError` e eroarea standard din Python pentru „încă neimplementat”. În etapa 4, aici se va adăuga ramura pentru corelații. Restul codului nu se schimbă: primește grupuri de aceeași formă, indiferent de tipul regulii.

### 3.8 `join_ref_groups(plan, all_ref_groups)`

**Primește** `all_ref_groups: List[Dict[Tuple[str, ...], Dict[str, Any]]]`, o listă cu câte un dicționar de grupuri pentru fiecare regulă, **în ordinea din `plan["refs"]`**. Valoarea reală:

```
all_ref_groups = [
  { ("admin","dc01"): {...count 3...}, ("bob","dc01"): {...count 1...} },     <- poziția 0 = failed_logon
  { ("admin","dc01"): {...count 1...}, ("dave","ws02"): {...count 1...} }     <- poziția 1 = success_logon
]
```

**Întoarce** `Dict[Tuple[str, ...], Dict[str, Any]]`: pentru fiecare cheie, valorile și lista `matches`, cu câte o intrare pentru fiecare regulă care are cheia.

```
position = 0 (failed_logon)
   ("admin","dc01")  nou   -> joined[...] = {"values": ["admin","DC01"], "matches": []}, apoi + intrarea failed_logon
   ("bob","dc01")    nou   -> + intrarea failed_logon
position = 1 (success_logon)
   ("admin","dc01")  EXISTĂ -> doar + intrarea success_logon  (values rămân ["admin","DC01"], de la prima regulă)
   ("dave","ws02")   nou   -> + intrarea success_logon
```

**Rezultatul real:**

```
{
  ("admin", "dc01"): {"values": ["admin", "DC01"], "matches": [
       {"rule_id": "0d8e1f1c-...-000000000001", "count": 3, "first_seen": <10:01>, "last_seen": <10:03>},
       {"rule_id": "0d8e1f1c-...-000000000002", "count": 1, "first_seen": <10:05>, "last_seen": <10:05>}]},
  ("bob", "dc01"):   {"values": ["bob", "DC01"], "matches": [
       {"rule_id": "0d8e1f1c-...-000000000001", "count": 1, "first_seen": <10:04>, "last_seen": <10:04>}]},
  ("dave", "ws02"):  {"values": ["dave", "WS02"], "matches": [
       {"rule_id": "0d8e1f1c-...-000000000002", "count": 1, "first_seen": <10:07>, "last_seen": <10:07>}]}
}
```

**De ce `len(matches)` e numărul de reguli *distincte*.** O cheie apare cel mult o dată în dicționarul unei reguli (`add_bucket` unește dublurile), deci fiecare regulă adaugă cel mult o intrare pentru o cheie. Regulile din plan sunt deja distincte: importul din etapa 2 a eliminat referințele duble după cheia de identitate.

### 3.9 `temporal_matches(os_connector, events_index, plan, eval_window)`

Leagă cei trei pași din teorie:

```
pasul 1: all_ref_groups = [ref_groups(...) pentru fiecare ref]     (secțiunile 3.6, 3.7)
pasul 2: joined = join_ref_groups(plan, all_ref_groups)            (secțiunea 3.8)
pasul 3: op = "gte", count = 2
         ("admin","dc01"): len(matches) = 2 -> condition_is_met("gte", 2, 2) = True   -> păstrat
         ("bob","dc01"):   len(matches) = 1 -> condition_is_met("gte", 1, 2) = False  -> eliminat
         ("dave","ws02"):  len(matches) = 1 -> False                                  -> eliminat
```

**Rezultatul real** are aceeași formă ca `joined`, dar doar cu grupul `("admin", "dc01")`.

Funcția e separată de `evaluate_temporal` pentru etapa 4. Când o regulă `temporal` e la rândul ei referențiată de altă corelație, părintele are nevoie doar de **grupurile** pentru care copilul se declanșează, nu de alerte. `temporal_matches` dă exact asta.

`condition_is_met` e funcția din `correlation_plan.py` (etapa 2), folosită acolo la import ca să verifice că o condiție poate fi îndeplinită.

### 3.10 `temporal_alert(rule, plan, group, eval_window)`

Construiește un obiect `Alert` (clasa existentă din `alerts.py`) pentru un grup.

| Câmpul alertei | De unde vine | Valoarea reală |
|---|---|---|
| `group_key` | `plan["group_by"][i]` → `group["values"][i]` | `{"user": "admin", "Hostname": "DC01"}` |
| `hostname` | primul dintre `Hostname`, `ComputerName`, `host.name`, `host` din `group_key` | `"DC01"` |
| `event_count` | suma `count` din `matches` | 3 + 1 = `4` |
| `time_window_start`, `time_window_end` | fereastra de **evaluare** | `10:00`, `10:10` |
| `timestamp` | sfârșitul ferestrei | `10:10` |
| `summary_data.matched_rules` | câte o intrare pentru fiecare regulă potrivită, cu timpii transformați în text | vezi alerta din secțiunea 2.3 |
| `summary_data.first_seen` / `last_seen` | cel mai devreme / cel mai târziu eveniment din toate regulile | `10:01` / `10:05` |

`group_key` folosește numele din YAML, inclusiv alias-ul `user`, la fel cum `event_count` folosește `group_fields`.

**`@timestamp` din alertă.** `Alert.to_dict()` pune în `@timestamp` valoarea `time_window_end` când aceasta există. De aceea `@timestamp` e `10:10`, momentul evaluării. Momentele evenimentelor sunt în `summary_data`.

**Diferență față de `event_count`.** Alertele `event_count` pun în `time_window_start` începutul ferestrei **scheduler-ului** (`10:09`). Alertele `temporal` pun începutul ferestrei de **evaluare** (`10:00`), adică perioada care a fost cu adevărat analizată.

**Expresia `A if condiție else B`** dă `A` când condiția e adevărată și `B` altfel. De exemplu, `to_iso(match["first_seen"]) if match["first_seen"] else None` înseamnă: textul ISO dacă există un timp, altfel `None`.

### 3.11 `evaluate_temporal(os_connector, events_index, rule, window)`

E funcția pe care o va apela `run_window` în etapa 5.

1. `plan = rule.correlation_plan`. Dacă `type` nu e `"temporal"` sau planul are `skip_reason`, se aruncă `ValueError`, de exemplu `"Failed and successful logon: rule skipped at import: unresolved reference: x"`.
2. `eval_window = evaluation_window(plan, window)` dă `[10:00, 10:10)`.
3. `matches = temporal_matches(...)` dă `{("admin", "dc01"): {...}}`.
4. Pentru fiecare cheie, **în ordine sortată**, se adaugă `temporal_alert(...)`. Tuplurile se sortează ca în dicționar: după primul element, apoi după al doilea. Același răspuns dă deci mereu alertele în aceeași ordine.

**Întoarce** `List[Alert]`; în exemplu, o singură alertă. Excepțiile (eroare OpenSearch, prea multe grupuri, corelație referențiată) **nu** sunt prinse aici: ajung la cel care a apelat funcția, care decide ce face cu ele.

**Fără `group-by`.** Toate evenimentele formează un singur grup, cu cheia `()`. Pentru `failed_logon`:

```
cererea:   size 0, query_string + range, "track_total_hits": true,
           "aggs": {"first_seen": {"min": ...}, "last_seen": {"max": ...}}        (fără composite)
răspunsul: {"hits": {"total": {"value": 5, ...}},
            "aggregations": {"first_seen": {"value": 1767261660000.0}, "last_seen": {"value": 1767261960000.0}}}
grupurile: {(): {"values": [], "count": 5, "first_seen": <10:01>, "last_seen": <10:06>}}
```

Aici evenimentul de la 10:06 **e** numărat, pentru că nu se grupează după niciun câmp. Alerta are `group_key` gol, iar `to_dict()` nu mai include acest câmp.

---

## 4. Cum a fost testat

Scriptul de test e în scratchpad (`stage3\test_stage3.py`). Planul folosit e cel produs de importul real din etapa 2, iar OpenSearch e înlocuit cu un **FakeOS**: un obiect care răspunde la cereri ca OpenSearch. Pentru fiecare query, FakeOS are lista lui de evenimente. Aplică filtrul `range`, grupează după câmpurile din `composite` (sare evenimentele fără valoare), sortează grupurile, întoarce paginile după `after` și calculează `min` / `max` pe timp.

Rezultat: **29/29** verificări trec. Ce verifică:

| Ce | Rezultat |
|---|---|
| fereastra de evaluare | `600` s, niciodată sub fereastra scheduler-ului; `[10:00, 10:10)` |
| exemplul | o singură alertă `(admin, DC01)`, `event_count` 4, reguli 2 din 2, `first_seen` 10:01, `last_seen` 10:05 |
| cererile | 4 cereri; câmpurile `TargetUserName.keyword` / `SubjectUserName.keyword` din alias; `after` la pagina 2 |
| pagini de câte 1 grup | aceleași alerte, 3 + 3 cereri |
| prea multe grupuri | `RuntimeError "... the group-by is too wide"` |
| condiția `gte 1` | alerte pentru admin, bob și dave; carol nu, fiind în afara ferestrei |
| `ADMIN` și `admin` în aceeași regulă | un singur grup, 3 + 1 = 4 evenimente |
| fără `group-by` | o alertă cu `group_key` gol și 5 + 2 = 7 evenimente; o cerere pentru fiecare regulă, cu `track_total_hits` |
| fereastră fără evenimente | nicio alertă |
| o sub-interogare eșuată (HTTP 503) | excepție, fără join parțial |
| referință la o corelație | `NotImplementedError` până la etapa 4 |
| plan cu `skip_reason` | `ValueError` |

`test_loopback.py` dă aceleași rezultate ca înainte: `main.py` nu a fost modificat.

---

## 5. Ce urmează

- **Etapa 4: chaining.** O regulă `temporal` poate referenția o corelație:
  - un copil `event_count` se declanșează la tick-ul `e` dacă numărul lui de evenimente în `[e - L_copil, e)` atinge pragul. Părintele ia în considerare tick-urile `e` din `(E - L_părinte, E]`. Numărarea se face cu o histogramă pe timp (`date_histogram`);
  - un copil `temporal` se evaluează recursiv cu `temporal_matches`;
  - cheia copilului se proiectează pe cheia părintelui cu `project` din plan.
- **Etapa 5: legarea în `run_window`.** Regulile `temporal` se lansează în paralel cu celelalte; erorile ajung în `failures`; se aplică același cooldown ca la `event_count`; regulile cu `skip_reason` se afișează o singură dată.
- **Etapa 6:** un script de test în proiect (`test_temporal.py`), în stilul `test_loopback.py`.
