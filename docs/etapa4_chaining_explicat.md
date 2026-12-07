# Etapa 4: chaining, adică o regulă `temporal` care folosește alte corelații

Documentul explică ce s-a adăugat în [`modules/parser/temporal.py`](../modules/parser/temporal.py) în etapa 4. Pentru planuri, vezi [corelatii_explicat.md](corelatii_explicat.md) (etapele 1–2). Pentru sub-interogări, join și alerte, vezi [etapa3_temporal_explicat.md](etapa3_temporal_explicat.md) (etapa 3).

**Ce face etapa 4.** O regulă `temporal` poate referenția acum:
- o corelație `event_count` (de exemplu „cel puțin 5 logon-uri eșuate în 5 minute”);
- o altă corelație `temporal`, pe mai multe niveluri (cel mult 4, limita din etapa 2).

**Ce nu face încă.** `main.py` nu apelează codul nou. Legarea în `run_window` (lansare, cooldown, `failures`) e etapa 5.

Toate valorile din secțiunile 2 și 4 sunt **reale**: au fost copiate din rularea codului pe exemplul din secțiunea 2, cu OpenSearch simulat (FakeOS).

Cuprins:

1. [Teoria](#1-teoria)
2. [Exemplul](#2-exemplul)
3. [Ce s-a schimbat în codul din etapa 3](#3-ce-s-a-schimbat-în-codul-din-etapa-3)
4. [Codul nou, pas cu pas](#4-codul-nou-pas-cu-pas)
5. [Cum a fost testat](#5-cum-a-fost-testat)
6. [Limite și ce urmează](#6-limite-și-ce-urmează)

---

## 1. Teoria

### 1.1 Ce înseamnă „o corelație s-a potrivit”

Pentru o regulă atomică, întrebarea din etapa 3 era simplă: „are evenimente în fereastra `[E - L, E)`?”.

O corelație **nu are evenimente proprii**. Ea **se declanșează** (dă o alertă) la un **tick** al scheduler-ului. Tick-urile sunt momentele de sfârșit ale ferestrelor scheduler-ului: cu `interval` 60 s, ele sunt 10:01, 10:02, ..., 10:10, ...

`many_failed` („cel puțin 5 logon-uri eșuate în 5 minute, pentru același utilizator pe același calculator”) se declanșează la tick-ul `e` pentru un grup dacă grupul are cel puțin 5 evenimente în **fereastra proprie** a regulii, `[e - 5 min, e)`.

### 1.2 Regula: copilul trebuie să se fi declanșat la un tick din `(E - L_părinte, E]`

Părintele (`bf_then_success`) e evaluat la tick-ul `E`, cu fereastra `[E - L_P, E)`. Corelația referențiată (copilul) contează ca potrivită pentru un grup dacă **s-a declanșat** pentru acel grup la unul dintre tick-urile:

```
E, E - Δ, E - 2Δ, ...   care sunt în (E - L_P, E]          (Δ = intervalul scheduler-ului)
```

Cu `E = 10:10`, `L_P = 600 s` și `Δ = 60 s`, acestea sunt **10 tick-uri**: 10:01, 10:02, ..., 10:10.

**De ce tocmai aceste tick-uri:**
- Sunt exact momentele în care copilul ar fi dat alerte **singur**, în ultimele `L_P` secunde. Părintele vede deci același lucru indiferent dacă regula copil e activată (`enabled = 1`) sau nu.
- **Tick-ul curent `E` e inclus.** La `E`, copilul folosește doar evenimente de **dinainte** de `E`, deci aceleași evenimente pe care le vede și părintele. Fără `E`, un atac terminat chiar în ultimul minut (cazul `dave` din exemplu) ar fi detectat abia la tick-ul următor.
- **`E - L_P` e exclus.** Rămân astfel exact `L_P / Δ` tick-uri, la fel de multe câte minute are fereastra.

Notația `(a, b]` înseamnă „de la `a` exclusiv până la `b` inclusiv”: invers față de `[a, b)`, folosit pentru evenimente.

### 1.3 Calculul, pe exemplul `admin`

Evenimentele 4625 ale lui `admin` pe `DC01`: 10:01:10, 10:01:40, 10:02:20, 10:03:05, 10:04:50.

| Tick `e` | Fereastra copilului `[e - 5 min, e)` | Evenimente | `gte 5`? |
|---|---|---|---|
| 10:01 | [09:56, 10:01) | 0 | nu |
| 10:02 | [09:57, 10:02) | 2 | nu |
| 10:03 | [09:58, 10:03) | 3 | nu |
| 10:04 | [09:59, 10:04) | 4 | nu |
| **10:05** | [10:00, 10:05) | **5** | **da** |
| **10:06** | [10:01, 10:06) | **5** | **da** |
| 10:07 | [10:02, 10:07) | 3 | nu |
| 10:08 | [10:03, 10:08) | 2 | nu |
| 10:09 | [10:04, 10:09) | 1 | nu |
| 10:10 | [10:05, 10:10) | 0 | nu |

`many_failed` se declanșează pentru `admin` la 10:05 și 10:06. Ambele tick-uri sunt în `(10:00, 10:10]`, deci pentru părinte, la 10:10, `many_failed` **s-a potrivit** pentru `(admin, DC01)`.

### 1.4 De ce o histogramă, nu câte o interogare pentru fiecare tick

Tabelul de mai sus are 10 ferestre, adică 10 interogări OpenSearch dacă fiecare tick s-ar evalua separat. Pe un lanț de mai multe niveluri costul se înmulțește. În exemplul cu 3 niveluri (secțiunea 1.5), `outer` ar avea nevoie de `bf` la 30 de tick-uri, iar `bf`, la fiecare dintre ele, de `many_failed` la 10 tick-uri: sute de interogări pentru o singură evaluare.

Soluția: **o singură cerere** pentru fiecare regulă, care întoarce o **histogramă**, adică numărul de evenimente ale fiecărui grup în fiecare „găleată” (bucket) de timp de `g` secunde:

```
(admin, DC01):  10:01 -> 2 evenimente,  10:02 -> 1,  10:03 -> 1,  10:04 -> 1
```

Fereastra oricărui tick se obține apoi în Python, adunând găleți întregi. De exemplu, `[10:00, 10:05)` = 10:00 + 10:01 + 10:02 + 10:03 + 10:04 = 0 + 2 + 1 + 1 + 1 = 5.

**Lungimea găleții: `g = cmmdc(Δ, L)`** (cel mai mare divizor comun). Ca adunarea să fie exactă, nicio fereastră nu are voie să înceapă sau să se termine **în mijlocul** unei găleți. Ferestrele încep la `tick - L` și se termină la `tick`, iar tick-urile sunt la distanță `Δ` unul de altul. `g` trebuie deci să dividă și `Δ`, și `L`, iar cel mai mare număr cu această proprietate e cmmdc-ul (găleți mai mari înseamnă mai puține găleți):

| `Δ` | `L` | `g` |
|---|---|---|
| 60 | 300 | 60 |
| 60 | 90 | 30 (o fereastră de 90 s = 3 găleți de 30 s) |
| 120 | 300 | 60 |

**Unde încep gălețile (`offset`).** OpenSearch începe gălețile la multipli de `g` numărați de la 1 ianuarie 1970. Noi avem nevoie ca o găleată să înceapă exact la `E`. `offset = E mod g` le mută în locul potrivit. Când tick-urile cad la minut fix, `offset` e 0.

### 1.5 Lanțuri pe mai multe niveluri

`outer` referențiază `bf_then_success`, care referențiază `many_failed`:

```
outer (temporal, 30 min, group-by Hostname)
 ├── bf_then_success (temporal, 10 min, group-by user + Hostname)
 │     ├── many_failed (event_count, 5 min)
 │     └── success_logon (atomic)
 └── failed_logon (atomic)
```

Fiecare nivel trebuie să știe **la ce tick-uri** s-a declanșat nivelul de dedesubt:
- `outer`, la `E = 10:10`, are nevoie de tick-urile lui `bf` din `(09:40, 10:10]`: **30 de tick-uri**;
- `bf` e deci evaluat la 30 de tick-uri. **La fiecare** dintre ele are nevoie de tick-urile lui `many_failed` din `(tick - 600 s, tick]`. Toate împreună acoperă `(09:31, 10:10]`, adică **39 de tick-uri**.

Formula generală (funcția `chained_activity`):

```
tick-uri necesare copilului = tick_count((n - 1) · Δ + L_părinte, Δ)
                              n = câte tick-uri are părintele

outer: n = 1,  L = 1800  ->  tick_count(1800, 60) = 30      (pentru bf)
bf:    n = 30, L = 600   ->  tick_count(2340, 60) = 39      (pentru many_failed)
```

Pentru un copil `temporal`, regulile **atomice** referențiate de el sunt și ele citite tot dintr-o histogramă, pe tick-urile lui.

### 1.6 Proiecția, la rulare

Copilul grupează după câmpurile **lui**, iar `refs[i]["project"]` din plan (calculat în etapa 2) spune ce poziții din cheia copilului formează cheia părintelui:

| Copil | Cheia copilului | `project` | Cheia părintelui |
|---|---|---|---|
| `many_failed` în `bf` | `("admin", "dc01")` | `[0, 1]` | `("admin", "dc01")` |
| `bf` în `outer` | `("admin", "dc01")` | `[1]` | `("dc01",)` |

Mai multe chei ale copilului pot da **aceeași** cheie a părintelui, de exemplu `(admin, dc01)` și `(bob, dc01)` dau ambele `("dc01",)`. Ele se unesc.

### 1.7 Ce înseamnă `count` pentru o corelație

Pentru o regulă atomică, `count` e numărul de evenimente. Pentru o corelație, `count` e **cel mai mare** număr atins într-o fereastră în care s-a declanșat (pentru `many_failed` la `admin`: 5).

Nu e o sumă: ferestrele copilului se suprapun. Fereastra de la 10:05 și cea de la 10:06 conțin aceleași 5 evenimente, iar o sumă le-ar număra de două ori (10).

Pentru un copil `temporal`, `count` la un tick e suma `count`-urilor regulilor lui potrivite la acel tick. Pentru `bf`: 5 (`many_failed`) + 1 (`success_logon`) = 6.

---

## 2. Exemplul

### 2.1 Regulile

Regulile atomice sunt `failed_logon` (4625) și `success_logon` (4624), ca în etapele anterioare. Corelațiile:

```yaml
# many_failed.yml
title: Many failed logons
name: many_failed
correlation:
  type: event_count
  rules: [failed_logon]
  group-by: [TargetUserName, Hostname]
  timespan: 5m
  condition: {gte: 5}

# bf_then_success.yml
title: Brute force followed by success
name: bf_then_success
correlation:
  type: temporal
  rules: [many_failed, success_logon]
  group-by: [user, Hostname]
  timespan: 10m
  aliases:
    user:
      many_failed: TargetUserName
      success_logon: SubjectUserName

# outer.yml
title: Host with brute force and failed logons
name: outer
correlation:
  type: temporal
  rules: [bf_then_success, failed_logon]
  group-by: [Hostname]
  timespan: 30m
```

Planul lui `bf_then_success` e cel din etapa 2. Planul lui `many_failed` e copiat în `refs[0]["plan"]`, cu `"project": [0, 1]`. Planul lui `outer` (valoare reală, scurtată):

```json
{
  "v": 1, "type": "temporal", "rule_id": "Host with brute force and failed logons",
  "group_by": ["Hostname"], "lookback": 1800, "condition": {"op": "gte", "count": 2}, "generate": false,
  "refs": [
    {"kind": "correlation", "rule_id": "Brute force followed by success", "project": [1],
     "plan": {"...planul complet al lui bf_then_success, care conține și planul lui many_failed..."}},
    {"kind": "atomic", "rule_id": "0d8e1f1c-0000-4000-8000-000000000001",
     "query": "Channel:(\"Security\") AND (EventID:4625)",
     "fields": ["Hostname.keyword"], "source_fields": ["Hostname"]}
  ]
}
```

### 2.2 Evenimentele

Toate sunt pe 1 ianuarie 2026.

| Utilizator, calculator | Logon-uri eșuate (4625, `TargetUserName`) | Logon reușit (4624, `SubjectUserName`) |
|---|---|---|
| admin, DC01 | 10:01:10, 10:01:40, 10:02:20, 10:03:05, 10:04:50 | 10:08:00, scris **Admin / dc01** |
| bob, DC01 | 10:02, 10:03, 10:04, 10:05 (**doar 4**) | 10:05:30 |
| carol, WS01 | 09:50:10, 09:51, 09:52, 09:53, 09:54 (**devreme**) | 10:03:00 |
| dave, WS02 | 10:05:10, 10:06:00, 10:07:30, 10:08:45, 10:09:50 (**ultimul minut**) | 10:06:30 |

### 2.3 `bf_then_success` la 10:10 (fereastra scheduler-ului `[10:09, 10:10)`)

| Grup | `many_failed` s-a declanșat la... | În `(10:00, 10:10]`? | `success_logon` în `[10:00, 10:10)`? | Reguli | Alertă |
|---|---|---|---|---|---|
| admin, DC01 | 10:05, 10:06 | da | da (10:08) | 2 | **da** |
| dave, WS02 | 10:10 (fereastra `[10:05, 10:10)` are 5) | da (tick-ul curent e inclus) | da (10:06:30) | 2 | **da** |
| bob, DC01 | niciodată (maximum 4) | — | da | 1 | nu |
| carol, WS01 | 09:55 | **nu** | da (10:03) | 1 | nu |

### 2.4 `bf_then_success` la 10:04

La tick-ul 10:04, tick-urile luate în considerare sunt `(09:54, 10:04]`. `many_failed` s-a declanșat pentru `carol` la 09:55, iar logon-ul ei reușit (10:03) e în `[09:54, 10:04)`, deci **`carol` primește alertă la 10:04**. Rularea reală confirmă: grupul `{"user": "carol", "Hostname": "WS01"}`, cu `many_failed` `event_count` 5 (09:50:10 → 09:54:00).

La 10:10 brute force-ul lui `carol` era deja prea vechi; la 10:04, când se termina, a fost detectat.

### 2.5 `outer` la 10:10 (fereastra `[09:40, 10:10)`)

`bf` evaluat pe cele 30 de tick-uri `(09:40, 10:10]` se declanșează pentru:
- `(admin, DC01)` la 10:09 și 10:10;
- `(carol, WS01)` la 10:04 (secțiunea 2.4);
- `(dave, WS02)` la 10:10.

Proiectate pe `Hostname`, acestea dau DC01, WS01 și WS02. `failed_logon` are evenimente în `[09:40, 10:10)` pe toate trei calculatoarele, deci **3 alerte**:

| Calculator | `bf` (count) | `failed_logon` (evenimente) | `event_count` alertă |
|---|---|---|---|
| DC01 | 6 | 9 (admin 5 + bob 4) | 15 |
| WS01 | 6 | 5 | 11 |
| WS02 | 6 | 5 | 11 |

---

## 3. Ce s-a schimbat în codul din etapa 3

| Ce | Înainte (etapa 3) | Acum |
|---|---|---|
| `ref_groups(...)` | 4 parametri; pentru o corelație: `NotImplementedError` | parametru nou `step_seconds`; pentru o corelație apelează `correlation_ref_groups` |
| `temporal_matches(...)` | 4 parametri | parametru nou `step_seconds`, transmis mai departe lui `ref_groups` |
| `evaluate_temporal(...)` | — | calculează `step_seconds` = lungimea ferestrei scheduler-ului (`10:10 - 10:09` = 60) și refuză o fereastră goală |
| `atomic_ref_query(...)` | construia singură filtrele și sub-agregările | folosește funcțiile mici `events_filters`, `time_aggregations` și `terms_sources`, comune cu cererea nouă pentru histogramă. **Cererea trimisă e identică.** |
| `add_bucket(...)` | aduna singură `count`, `first_seen`, `last_seen` | folosește `add_to_summary`, comună cu codul nou |
| `lookback_seconds_of(...)` | calcula singură `max(...)` | folosește `plan_lookback(plan, step_seconds)`, care e nevoie și pentru copii (aceștia nu au fereastră de scheduler proprie, doar `step_seconds`) |

Testele etapei 3 trec în continuare (29/29). Singura verificare modificată e cea pentru o corelație referențiată: înainte aștepta `NotImplementedError`, acum un plan de copil gol dă `ValueError "... cannot be evaluated"`.

---

## 4. Codul nou, pas cu pas

### 4.0 Privire de ansamblu

```
evaluate_temporal(bf, fereastra [10:09, 10:10))                 (etapa 3)
 └─ temporal_matches(..., step_seconds=60)                       (etapa 3)
      ├─ ref_groups(refs[0] = many_failed)
      │    └─ correlation_ref_groups(...)                        nou: același format de ieșire ca atomic_ref_groups
      │         └─ chained_activity(..., n=1, owner_lookback=600)
      │              ├─ correlation_activity(planul copilului, 10 tick-uri)
      │              │    └─ event_count_activity -> windowed_activity
      │              │                                  ├─ histogram_groups -> histogram_query (o cerere pe pagină)
      │              │                                  └─ window_summary (pentru fiecare tick)
      │              └─ proiecție + keep_strongest
      ├─ ref_groups(refs[1] = success_logon) -> atomic_ref_groups (etapa 3, neschimbat)
      ├─ join_ref_groups                                          (etapa 3, neschimbat)
      └─ condiția                                                 (etapa 3, neschimbat)

pentru un copil temporal (outer -> bf):
correlation_activity -> temporal_activity(bf, 30 tick-uri)
                          ├─ atomic_activity(success_logon)  -> windowed_activity (histogramă)
                          ├─ chained_activity(many_failed)   -> correlation_activity(..., 39 tick-uri)   (recursivitate)
                          └─ join + condiția, la fiecare tick
```

Ideea: tot ce era în etapa 3 rămâne pentru **regula de sus**, evaluată la un singur tick. Codul nou calculează pentru o corelație referențiată **„la ce tick-uri s-a declanșat, pentru ce grup”**, apoi transformă rezultatul în forma pe care o așteaptă join-ul din etapa 3.

### 4.1 Structura nouă: „activitatea” unei reguli

```
activity: Dict[Tuple[str, ...], Dict[str, Any]]
  = { cheie normalizată: {"values": [valori ca în evenimente],
                          "ticks": { tick (datetime): {"count": n, "first_seen": datetime, "last_seen": datetime} } } }
```

`"ticks"` conține **doar** tick-urile la care regula e activă pentru acea cheie:
- o regulă atomică e activă dacă fereastra dinaintea tick-ului are cel puțin un eveniment al grupului;
- o corelație e activă dacă s-a declanșat la acel tick.

Valoarea reală pentru `many_failed` pe cele 10 tick-uri până la 10:10 (`<10:05:00>` înseamnă `datetime(2026, 1, 1, 10, 5, tzinfo=utc)`):

```
{
  ("admin", "dc01"): {"values": ["admin", "DC01"],
                      "ticks": {<10:05:00>: {"count": 5, "first_seen": <10:01:10>, "last_seen": <10:04:50>},
                                <10:06:00>: {"count": 5, "first_seen": <10:01:10>, "last_seen": <10:04:50>}}},
  ("dave", "ws02"):  {"values": ["dave", "WS02"],
                      "ticks": {<10:10:00>: {"count": 5, "first_seen": <10:05:10>, "last_seen": <10:09:50>}}}
}
```

`bob` lipsește: nu s-a declanșat la niciun tick.

**Un dicționar cu chei `datetime`.** Orice valoare care nu se schimbă poate fi cheie de dicționar, inclusiv un `datetime`. `ticks[<10:05:00>]` dă informația de la tick-ul 10:05. Testul `tick in ticks` răspunde la întrebarea „regula e activă la acest tick?”.

### 4.2 Timp: `epoch_ms`, `from_epoch_ms`, `plan_lookback`

| Funcție | Exemplu real |
|---|---|
| `epoch_ms(10:10:00)` | `1767262200000`, milisecunde de la 1970-01-01 |
| `from_epoch_ms(1767262200000)` | `datetime(2026, 1, 1, 10, 10, utc)` |
| `plan_lookback(plan_many_failed, 60)` | `max(300, 60)` = `300` |

`epoch_ms` folosește `(ts - EPOCH) // timedelta(milliseconds=1)`: o durată împărțită exact la o milisecundă. Rezultatul e un întreg exact, fără erorile de rotunjire ale numerelor cu virgulă (`float`). E important pentru că tick-urile se compară **la egalitate** cu începuturile gălețile.

### 4.3 Tick-uri: `tick_count`, `ticks_ending_at`, `histogram_granularity`

**`tick_count(span, step)`** numără câte tick-uri `end, end - step, ...` sunt în `(end - span, end]`:

```
tick_count(600, 60)  = 10      (0·60, 1·60, ..., 9·60 sunt < 600)
tick_count(90, 60)   = 2       (0 și 60 sunt < 90; 120 nu)
tick_count(1800, 60) = 30
tick_count(2340, 60) = 39
```

Bucla `while count * step_seconds < span_seconds` mărește `count` cât timp tick-ul `end - count·step` e încă în interval.

**`ticks_ending_at(end, count, step)`** întoarce lista tick-urilor, de la cel mai vechi la cel mai nou. Valoarea reală:

```
ticks_ending_at(10:10, 10, 60) = [10:01, 10:02, 10:03, 10:04, 10:05, 10:06, 10:07, 10:08, 10:09, 10:10]
```

Lista se construiește de la `end` înapoi; `ticks.reverse()` o întoarce în ordine crescătoare. `end` e rotunjit în jos la milisecundă, ca timpii trimiși la OpenSearch (`to_iso`). Un `end` de 10:10:07.250999 devine 10:10:07.250 (verificat în test).

**`histogram_granularity(60, 300)` = `math.gcd(60, 300)` = 60.** `math.gcd` e funcția Python pentru cel mai mare divizor comun.

### 4.4 `histogram_query(...)`: cererea pentru histogramă

Pentru `many_failed`, cele 10 tick-uri 10:01..10:10 au ferestre de 300 s. Fereastra celui mai vechi tick începe la 10:01 − 5 min = **09:56**, deci histograma acoperă `[09:56, 10:10)`. Cererea reală:

```json
{
  "size": 0,
  "query": {"bool": {"filter": [
    {"query_string": {"query": "Channel:(\"Security\") AND (EventID:4625)", "analyze_wildcard": true, "default_operator": "AND"}},
    {"range": {"@timestamp": {"gte": "2026-01-01T09:56:00.000Z", "lt": "2026-01-01T10:10:00.000Z"}}}
  ]}},
  "aggs": {"groups": {
    "composite": {"size": 1000, "sources": [
      {"f0": {"terms": {"field": "TargetUserName.keyword"}}},
      {"f1": {"terms": {"field": "Hostname.keyword"}}},
      {"t":  {"date_histogram": {"field": "@timestamp", "fixed_interval": "60s", "offset": "0ms"}}}
    ]},
    "aggs": {"first_seen": {"min": {"field": "@timestamp"}}, "last_seen": {"max": {"field": "@timestamp"}}}
  }}
}
```

Față de cererea din etapa 3 s-a adăugat doar sursa `"t"`:
- `date_histogram` împarte evenimentele în găleți de timp;
- `fixed_interval: "60s"` e lungimea găleții (`g`);
- `offset: "0ms"` înseamnă că 10:10 e deja multiplu de 60 s.

Un bucket al răspunsului are acum cheia `(utilizator, calculator, începutul găleții)`.

### 4.5 `histogram_groups(...)`: citirea răspunsului

Răspunsul real are **13 bucket-uri**: admin 4 (10:01–10:04), bob 4 (10:02–10:05) și dave 5 (10:05–10:09). Evenimentele lui `carol` (09:50–09:54) sunt în afara intervalului `[09:56, 10:10)`. Primele trei:

```json
[
  {"key": {"f0": "admin", "f1": "DC01", "t": 1767261660000}, "doc_count": 2,
   "first_seen": {"value": 1767261670000.0}, "last_seen": {"value": 1767261700000.0}},
  {"key": {"f0": "admin", "f1": "DC01", "t": 1767261720000}, "doc_count": 1, ...},
  {"key": {"f0": "admin", "f1": "DC01", "t": 1767261780000}, "doc_count": 1, ...}
]
```

`"t": 1767261660000` e începutul găleții, 10:01:00, în milisecunde. `after_key` e `{"f0": "dave", "f1": "WS02", "t": 1767262140000}` (ultimul bucket, dave la 10:09), iar pagina 2 e goală. Paginarea funcționează ca în etapa 3.

Pentru fiecare bucket:

```
values       = [bucket["key"]["f0"], bucket["key"]["f1"]] = ["admin", "DC01"]
key          = normalized_key(values)                     = ("admin", "dc01")
bucket_start = from_epoch_ms(1767261660000)               = 10:01:00
groups[key]["buckets"][10:01:00]  += doc_count 2, first_seen 10:01:10, last_seen 10:01:40
```

**Rezultatul real** are cheile `("admin", "dc01")`, `("bob", "dc01")` și `("dave", "ws02")`. Pentru `admin`:

```
{"values": ["admin", "DC01"],
 "buckets": {<10:01:00>: {"count": 2, "first_seen": <10:01:10>, "last_seen": <10:01:40>},
             <10:02:00>: {"count": 1, "first_seen": <10:02:20>, "last_seen": <10:02:20>},
             <10:03:00>: {"count": 1, "first_seen": <10:03:05>, "last_seen": <10:03:05>},
             <10:04:00>: {"count": 1, "first_seen": <10:04:50>, "last_seen": <10:04:50>}}}
```

Tipul: `Dict[Tuple[str, ...], Dict[str, Any]]`. Câmpul `"buckets"` e un `Dict[datetime, Dict[str, Any]]`.

### 4.6 `window_summary(buckets, window_start, window_end)`

Adună gălețile care **încep** în `[window_start, window_end)`. Întoarce `None` dacă fereastra nu are niciun eveniment. Valori reale pentru `admin`:

| Apelul | Rezultat |
|---|---|
| `window_summary(admin, 09:59, 10:04)` | `{"count": 4, "first_seen": 10:01:10, "last_seen": 10:03:05}` |
| `window_summary(admin, 10:00, 10:05)` | `{"count": 5, "first_seen": 10:01:10, "last_seen": 10:04:50}` |
| `window_summary(admin, 10:01, 10:06)` | `{"count": 5, ...}` |
| `window_summary(admin, 10:02, 10:07)` | `{"count": 3, "first_seen": 10:02:20, "last_seen": 10:04:50}` |
| `window_summary(admin, 10:05, 10:10)` | `None` |

E suficient să se compare **începutul** găleții: datorită lui `g` și `offset`, o găleată e fie complet în fereastră, fie complet în afara ei.

### 4.7 `windowed_activity`, `atomic_activity`, `event_count_activity`

**`windowed_activity(...)`** face munca pentru amândouă:

```
ticks       = ticks_ending_at(end, tick_number, step)              -> [10:01, ..., 10:10]
granularity = histogram_granularity(step, lookback)                -> 60
histogram   = histogram_groups(..., ticks[0] - lookback, ticks[-1], granularity)   -> [09:56, 10:10)
pentru fiecare cheie, pentru fiecare tick:
    summary = window_summary(buckets, tick - lookback, tick)
    fără evenimente                              -> tick-ul e sărit
    condition există și nu e îndeplinită         -> tick-ul e sărit
    altfel                                       -> active_ticks[tick] = summary
cheile fără niciun tick activ nu apar în rezultat
```

Cele două funcții diferă doar prin parametri:

| | `lookback` | `condition` |
|---|---|---|
| `atomic_activity(ref, ..., owner_lookback)` | fereastra **regulii care o referențiază** (owner) | `None`: un eveniment e suficient |
| `event_count_activity(plan, ...)` | fereastra **proprie** (`plan_lookback(plan, step)`) | `plan["condition"]`, de exemplu `gte 5` |

O regulă atomică nu are fereastră proprie: e privită prin fereastra corelației care o folosește. Un `event_count` numără în fereastra lui, exact ca atunci când rulează singur, cu același query și aceleași câmpuri din planul lui.

Rezultatul real al lui `event_count_activity(many_failed, 10 tick-uri până la 10:10)` e cel din secțiunea 4.1.

### 4.8 `chained_activity(...)` și `keep_strongest(...)`

Răspunde la întrebarea: „la ce tick-uri ale **owner-ului** (regula care referențiază) se consideră copilul potrivit, și pentru ce cheie a owner-ului?”.

**Parcurgerea reală pentru `bf` la 10:10** (`ref` = `many_failed`, `n = 1`, `owner_lookback = 600`):

```
child_span        = (1 - 1)·60 + 600 = 600
child_tick_number = tick_count(600, 60) = 10
child_activity    = correlation_activity(planul many_failed, ..., 10, 60)       -> secțiunea 4.1
owner_ticks       = [10:10]

copil ("admin","dc01"): values ["admin","DC01"], project [0,1] -> values ["admin","DC01"], key ("admin","dc01")
   owner_tick 10:10: tick-uri copil 10:05, 10:06 -> ambele în (10:00, 10:10] -> keep_strongest(..., 10:10, ...)
copil ("dave","ws02"):  tick copil 10:10 în (10:00, 10:10]                     -> keep_strongest(..., 10:10, ...)
```

**Rezultatul real:**

```
{("admin", "dc01"): {"values": ["admin", "DC01"], "ticks": {<10:10:00>: {"count": 5, "first_seen": <10:01:10>, "last_seen": <10:04:50>}}},
 ("dave", "ws02"):  {"values": ["dave", "WS02"],  "ticks": {<10:10:00>: {"count": 5, "first_seen": <10:05:10>, "last_seen": <10:09:50>}}}}
```

**`keep_strongest(ticks, tick, info)`** pune `info` la `ticks[tick]`. Dacă există deja ceva acolo (aici: tick-ul 10:05 și apoi 10:06 al copilului, ambele pe owner-tick-ul 10:10), păstrează **cel mai mare** `count`, cel mai devreme `first_seen` și cel mai târziu `last_seen` (motivul e în secțiunea 1.7).

Condiția `owner_tick - owner_window < child_tick and child_tick <= owner_tick` e exact intervalul `(E - L, E]`: `<` exclude începutul, `<=` include tick-ul curent.

### 4.9 `correlation_ref_groups(...)`: legătura cu etapa 3

Apelează `chained_activity` cu **un singur** tick (sfârșitul ferestrei regulii de sus) și transformă rezultatul în forma lui `atomic_ref_groups` din etapa 3. Valoare reală:

```
{("admin", "dc01"): {"values": ["admin", "DC01"], "count": 5, "first_seen": <10:01:10>, "last_seen": <10:04:50>},
 ("dave", "ws02"):  {"values": ["dave", "WS02"],  "count": 5, "first_seen": <10:05:10>, "last_seen": <10:09:50>}}
```

De aici înainte totul e ca în etapa 3. `join_ref_groups` unește acest rezultat cu cel al lui `success_logon`, care are 4 chei: `admin` (scris `Admin`/`dc01`), `bob`, `carol` și `dave`. Rezultă `admin` și `dave` cu 2 reguli, iar `bob` și `carol` cu 1. Condiția `gte 2` păstrează `admin` și `dave`.

### 4.10 `temporal_activity(...)`: un copil `temporal`, pe mai multe tick-uri

Face pentru **fiecare tick** ce face `temporal_matches` pentru unul singur:

```
pasul 1: pentru fiecare ref al copilului, activitatea lui pe tick-urile copilului
         atomic       -> atomic_activity(..., owner_lookback = lookback-ul copilului)
         correlation  -> chained_activity(...)     (recursivitate: alt nivel)
pasul 2: join pe chei; joined[key]["per_ref"][i] = tick-urile active ale ref-ului i ({} = niciodată)
pasul 3: pentru fiecare tick: matched_rules = câte ref-uri au tick-ul în per_ref
         dacă matched_rules > 0 și condiția e îndeplinită -> fired_ticks[tick] = suma count-urilor
```

**`per_ref`** e o listă cu câte un dicționar de tick-uri pentru fiecare regulă referențiată, în ordinea din plan. Se pornește cu `{}` (gol) pentru toate, apoi se completează. Valoarea reală pentru `admin` (doar tick-urile):

```
per_ref = [ {10:05, 10:06, 10:07, 10:08, 10:09, 10:10},   <- many_failed: s-a declanșat la 10:05 și 10:06, deci e potrivit
                                                             la orice tick al lui bf care are 10:05 sau 10:06 în (tick - 600 s, tick]
            {10:09, 10:10} ]                                <- success_logon: evenimentul de la 10:08:00 e în [tick - 600 s, tick)
```

Ambele reguli sunt active la 10:09 și 10:10, deci `bf` se declanșează pentru `admin` la aceste două tick-uri.

**`matched_rules > 0`.** Un grup există la un tick doar dacă măcar o regulă s-a potrivit atunci, la fel ca la regula de sus. Fără această verificare, o condiție ca `lt 2` ar fi adevărată și la tick-urile fără nicio regulă potrivită.

**Rezultatul real** pentru `bf`, evaluat ca și copil al lui `outer` pe 30 de tick-uri (`(09:40, 10:10]`):

```
{("admin", "dc01"): {"values": ["admin", "DC01"], "ticks": {<10:09:00>: {"count": 6, "first_seen": <10:01:10>, "last_seen": <10:08:00>},
                                                            <10:10:00>: {"count": 6, ...}}},
 ("carol", "ws01"): {"values": ["carol", "WS01"], "ticks": {<10:04:00>: {"count": 6, "first_seen": <09:50:10>, "last_seen": <10:03:00>}}},
 ("dave", "ws02"):  {"values": ["dave", "WS02"],  "ticks": {<10:10:00>: {"count": 6, "first_seen": <10:05:10>, "last_seen": <10:09:50>}}}}
```

**De ce `admin` începe la 10:09, nu la 10:08.** La 10:08, fereastra lui `success_logon` e `[09:58, 10:08)`, iar evenimentul de la exact 10:08:00 e exclus (sfârșitul ferestrei e exclusiv). La 10:09, `[09:59, 10:09)` îl conține.

Apoi `chained_activity(outer refs[0], n=1, owner_lookback=1800)` proiectează cu `[1]`. Rezultatul real:

```
{("dc01",): {"values": ["DC01"], "ticks": {<10:10:00>: {"count": 6, ...}}},
 ("ws01",): {"values": ["WS01"], "ticks": {<10:10:00>: {"count": 6, ...}}},
 ("ws02",): {"values": ["WS02"], "ticks": {<10:10:00>: {"count": 6, ...}}}}
```

### 4.11 `correlation_activity(...)`

Alege după `plan["type"]`:
- `"event_count"` → `event_count_activity`;
- `"temporal"` → `temporal_activity`;
- orice alt tip → `ValueError("chained correlation x: type value_count cannot be evaluated")`.

Prin această funcție trece recursivitatea: `temporal_activity` → `chained_activity` → `correlation_activity` → `temporal_activity` (sau `event_count_activity`) → ... Lanțul se termină mereu: adâncimea e limitată la 4 de import (etapa 2), iar ciclurile au fost refuzate tot atunci.

### 4.12 Alertele

Alerta reală pentru `admin` de la `bf` la 10:10 (câmpurile relevante):

```json
{
  "event_count": 6,
  "group_key": {"user": "admin", "Hostname": "DC01"},
  "time_window_start": "2026-01-01T10:00:00.000Z", "time_window_end": "2026-01-01T10:10:00.000Z",
  "summary_data": {
    "condition": "gte 2", "rules_matched": 2, "rules_total": 2,
    "matched_rules": [
      {"rule_id": "Many failed logons", "event_count": 5,
       "first_seen": "2026-01-01T10:01:10.000Z", "last_seen": "2026-01-01T10:04:50.000Z"},
      {"rule_id": "0d8e1f1c-0000-4000-8000-000000000002", "event_count": 1,
       "first_seen": "2026-01-01T10:08:00.000Z", "last_seen": "2026-01-01T10:08:00.000Z"}
    ],
    "first_seen": "2026-01-01T10:01:10.000Z", "last_seen": "2026-01-01T10:08:00.000Z"
  }
}
```

Corelația referențiată apare în `matched_rules` cu `rule_id`-ul ei (`"Many failed logons"`). Evenimentele ei pot fi mai vechi decât `time_window_start` (vezi `carol` la 10:04: 09:50:10), pentru că fereastra **copilului** a început înaintea celei a părintelui.

### 4.13 Câte cereri

| Evaluare | Cereri | Care |
|---|---|---|
| `bf` la 10:10 | 4 | histograma `many_failed` `[09:56, 10:10)` (2 pagini) + `success_logon` `[10:00, 10:10)` (2 pagini) |
| `outer` la 10:10 | 6 | histograma `many_failed` `[09:27, 10:10)` (2) + histograma `success_logon` `[09:31, 10:10)` (2) + `failed_logon` `[09:40, 10:10)` (2) |

Numărul de cereri depinde de numărul de reguli din lanț, **nu** de numărul de tick-uri. Ferestrele celor 30 de tick-uri ale lui `bf` și ale celor 39 de tick-uri ale lui `many_failed` se calculează în Python, din 2 histograme.

---

## 5. Cum a fost testat

Scripturile sunt în scratchpad (`stage4\`). Planurile sunt cele produse de importul real. FakeOS înțelege acum și sursa `date_histogram` (`fixed_interval`, `offset`).

**`test_stage4.py`: 22/22 verificări trec.**

| Ce | Rezultat |
|---|---|
| planurile importate | `bf`: copil `event_count` cu `project [0, 1]`; `outer`: copil `temporal` cu `project [1]` |
| funcțiile de timp | `tick_count`, `ticks_ending_at` (inclusiv rotunjirea la ms), `histogram_granularity`, `epoch_ms` |
| `bf` la 10:10 | alerte `admin` și `dave`; `many_failed` cu `count` 5 (10:01:10 → 10:04:50); `event_count` 6; 4 cereri |
| cererea de histogramă | interval `[09:56, 10:10)`; surse `f0`, `f1`, `t` (60s, offset 0ms) |
| `many_failed` singur | se declanșează: `admin` la 10:05 și 10:06, `dave` la 10:10; `bob` și `carol` nu |
| `bf` la 10:04 | alertă `carol` |
| `outer` la 10:10 | alerte DC01, WS01, WS02; 6 cereri |
| pagini de câte 1 grup | aceleași alerte |
| erori | histogramă eșuată → excepție, fără join parțial; tip de copil necunoscut → `ValueError` |
| **evaluatorul de referință** | **aceleași alerte în toate cele 704 evaluări** |

**Evaluatorul de referință** e un cod scurt, separat, care aplică **direct definiția** din secțiunea 1.2, fără histogramă. Pentru fiecare tick numără evenimentele fiecărei ferestre și se apelează recursiv pentru fiecare copil, la fiecare tick. E lent, dar evident corect. Comparația s-a făcut pe:
- 8 seturi aleatoare de evenimente (cu `Admin`/`admin`, `DC01`/`dc01` și evenimente fără utilizator);
- regulile `bf` și `outer`;
- 4 variante: pas 60 s, pas 120 s, copil cu fereastra de 90 s (deci găleți de 30 s) și sfârșit de fereastră nealiniat la secundă (10:xx:07.250);
- 11 momente de evaluare.

Total: 704 evaluări, dintre care 48 cu alerte.

**Verificare de control.** Ca să fie sigur că această comparație poate prinde o greșeală, am stricat intenționat referința:
- intervalul `[E - L, E]` în loc de `(E - L, E]` a dat 3 evaluări diferite;
- excluderea tick-ului curent a dat 14 evaluări diferite.

Comparația vede deci chiar și o diferență de un singur tick la marginea ferestrei.

Testele etapei 3 trec în continuare (29/29), iar `test_loopback.py` dă același rezultat ca înainte.

---

## 6. Limite și ce urmează

- **Tick-uri regulate.** Calculul presupune că scheduler-ul rulează la intervale egale (`--interval`), ceea ce e adevărat și la recuperarea ferestrelor rămase în urmă (catch-up), pentru că acolo ferestrele sunt tot consecutive. Dacă `--interval` se schimbă între două rulări, tick-urile „din trecut” sunt recalculate cu noul interval.
- **Numărul de găleți.** Pentru fiecare grup sunt cel mult `((tick-uri − 1) · Δ + L) / g` găleți (lungimea histogramei împărțită la lungimea găleții). Când `Δ` și `L` au un divizor comun mic (de exemplu `Δ = 60`, `L = 61` dă `g = 1` s), gălețile devin foarte multe. Peste 100 000 de perechi (grup, găleată), regula eșuează cu mesajul „group-by is too wide”, în loc să unească o listă incompletă.
- **Etapa 5:** legarea în `run_window`. Regulile `temporal` se lansează în paralel cu celelalte, erorile ajung în `failures`, se aplică același cooldown ca la `event_count`, iar regulile cu `skip_reason` se afișează o singură dată.
- **Etapa 6:** scriptul de test din proiect (`test_temporal.py`).
