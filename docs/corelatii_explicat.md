# Corelațiile Sigma în motorul HIDS: teorie, exemplu și cod

Documentul explică codul scris pentru corelațiile `temporal` și pentru chaining:

- [`modules/database/rules_db.py`](../modules/database/rules_db.py): coloana `correlation_plan`;
- [`modules/database/import_rules.py`](../modules/database/import_rules.py): importul regulilor;
- [`modules/parser/correlation_plan.py`](../modules/parser/correlation_plan.py): construirea planurilor.

Toate valorile din secțiunile 2 și 4 sunt **reale**: au fost copiate din rularea codului pe exemplul din secțiunea 2. Nu sunt inventate.

Cuprins:

1. [Teoria](#1-teoria)
2. [Exemplul](#2-exemplul)
3. [Cum se citesc tipurile din Python](#3-cum-se-citesc-tipurile-din-python)
4. [Codul, pas cu pas](#4-codul-pas-cu-pas)
5. [Ce face motorul acum cu planurile](#5-ce-face-motorul-acum-cu-planurile)

---

## 1. Teoria

### 1.1 Regula atomică

O regulă atomică descrie **un singur tip de eveniment**. Exemplu: „un logon eșuat”, adică evenimentul Windows 4625 din jurnalul Security.

```yaml
title: Failed logon
name: failed_logon
logsource: {product: windows, service: security}
detection:
  selection:
    EventID: 4625
  condition: selection
```

La import, motorul o traduce **o singură dată** într-un query Lucene pe care OpenSearch îl înțelege:

```
Channel:("Security") AND (EventID:4625)
```

La rulare, OpenSearch întoarce toate evenimentele care se potrivesc cu acest query.

### 1.2 Corelația

O corelație **nu descrie un eveniment**. Ea descrie o **relație între potrivirile altor reguli**. Are patru ingrediente:

| Ingredient | Ce înseamnă | Exemplu |
|---|---|---|
| `rules` | regulile referențiate (folosite) | `[failed_logon]` |
| `group-by` | câmpurile după care se formează grupurile | `[TargetUserName, Hostname]` = același utilizator pe același calculator |
| `timespan` | fereastra de timp | `5m` = 5 minute |
| `condition` | pragul | `gte: 5` = cel puțin 5 (greater than or equal) |

Tipurile de corelație din Sigma:

| Tip | Ce numără | Exemplu | Suportat acum |
|---|---|---|---|
| `event_count` | **evenimente**: cel puțin N potriviri pentru același grup | 5 logon-uri eșuate pentru același utilizator în 5 minute | da |
| `value_count` | **valori distincte** ale unui câmp | același utilizator pe 10 calculatoare diferite | nu (sărit) |
| `temporal` | **reguli distincte**: cel puțin N reguli diferite s-au potrivit pentru același grup | logon-uri eșuate ȘI un logon reușit, același utilizator, în 10 minute | planul da, evaluarea urmează |
| `temporal_ordered` | ca `temporal`, dar în ordinea dată | întâi eșecuri, apoi succes | nu (sărit) |

### 1.3 `temporal` în detaliu

`temporal` **numără reguli, nu evenimente**. Exemplu: o regulă cu `rules: [many_failed, success_logon]` și `group-by: [user, Hostname]`. Într-o fereastră de 10 minute:

| Grup (user, Hostname) | `many_failed` s-a potrivit? | `success_logon` s-a potrivit? | Reguli distincte | `gte 2`? |
|---|---|---|---|---|
| (admin, DC01) | da | da (1 eveniment) | 2 | **alertă** |
| (bob, DC01) | nu | da (**10** evenimente) | 1 | nu |

Pentru `bob`, cele 10 logon-uri reușite contează ca **o singură** regulă potrivită, nu ca 10.

Dacă YAML-ul nu are `condition`, pySigma pune automat `gte <numărul de reguli>`: toate regulile trebuie să se potrivească.

### 1.4 Referințele și identitatea unei reguli

O corelație își numește regulile sub `rules:`. O regulă poate fi numită în **mai multe feluri**:

- prin `id` (un UUID, de exemplu `0d8e1f1c-0000-4000-8000-000000000001`);
- prin `name` (`failed_logon`);
- prin `title` (`Failed logon`);
- prin numele fișierului fără extensie (`failed_logon` din `failed_logon.yml`).

Toate aceste nume duc la **aceeași regulă**. Codul îi dă regulii o „cheie de identitate” scurtă, de forma `tip:rule_id`, de exemplu `atomic:0d8e1f1c-0000-4000-8000-000000000001`. Dacă aceeași regulă e scrisă de două ori (o dată prin id, o dată prin name), cheia e aceeași și regula contează **o singură dată**. Asta e esențial pentru `temporal`, care numără reguli distincte.

### 1.5 Aliases

Uneori aceeași informație stă în **câmpuri cu nume diferite**, în funcție de eveniment. Utilizatorul e în `TargetUserName` la evenimentul 4625 și în `SubjectUserName` la alte evenimente. Alias-ul spune, pentru fiecare regulă, unde se găsește valoarea:

```yaml
group-by: [user, Hostname]
aliases:
  user:
    many_failed: TargetUserName     # la regula many_failed, "user" se citește din TargetUserName
    success_logon: SubjectUserName  # la regula success_logon, "user" se citește din SubjectUserName
```

`user` nu e un câmp real din evenimente; e un nume comun, inventat de autorul regulii.

### 1.6 Chaining: graful de dependențe

O corelație poate referenția **altă corelație** (chaining). Regulile formează un **graf**: regulile sunt noduri, iar „A folosește B” e o săgeată de la A la B.

```
bf_then_success (temporal)
 ├── many_failed (event_count)
 │     └── failed_logon (atomic)
 └── success_logon (atomic)
```

**Ordinea topologică.** O regulă se poate construi doar după ce regulile pe care le folosește sunt gata. Ordinea „copiii înaintea părinților” se numește ordine topologică. Codul o obține astfel: când întâlnește un copil `temporal`, îl construiește **imediat**, apelându-se pe sine (recursivitate), și abia apoi termină părintele.

**Ciclurile.** Dacă A folosește B și B folosește A (`A -> B -> A`), construcția n-ar avea sfârșit. Codul ține o listă cu regulile **aflate în construcție în acel moment**, numită „stivă” (`stack`). Dacă dă peste o regulă care e deja în listă, înseamnă că drumul s-a întors la ea: ciclu. Regula e refuzată.

**Adâncimea maximă.** Un lanț poate avea cel mult 4 niveluri (`MAX_CORRELATION_DEPTH = 4`), pentru că fiecare nivel adaugă interogări la fiecare fereastră.

### 1.7 Proiecția cheii

Copilul `many_failed` produce grupuri după câmpurile **lui**: `[TargetUserName, Hostname]`, deci o cheie de forma `("admin", "DC01")`. Părintele trebuie să aleagă din cheia copilului doar câmpurile pe care le folosește el, **în ordinea lui**. Lista de poziții alese se numește **proiecție**, termen din algebra relațională.

| Câmpurile copilului | Câmpurile părintelui | Proiecția | Cheia copilului | Cheia pentru părinte |
|---|---|---|---|---|
| `[TargetUserName, Hostname]` | `[TargetUserName, Hostname]` | `[0, 1]` | `("admin", "DC01")` | `("admin", "DC01")` |
| `[TargetUserName, Hostname]` | `[Hostname]` | `[1]` | `("admin", "DC01")` | `("DC01",)` |
| `[TargetUserName, Hostname]` | `[TargetSid]` | imposibil | | regula e sărită |

### 1.8 `text` și `.keyword`; `native` și `ecs`

**`text` vs `.keyword`.** Când OpenSearch primește un document fără o mapare stabilită dinainte, decide singur tipul fiecărui câmp:

- un **șir de caractere** devine câmp `text`: e împărțit în cuvinte mici, bun pentru căutare. **Nu poate fi grupat** (agregat). OpenSearch adaugă automat și un subcâmp `<câmp>.keyword`, cu valoarea exactă, care **poate** fi grupat;
- un **număr** devine câmp numeric (`long`), care poate fi grupat direct și **nu** are `.keyword`.

În indexul `windows-events` doar `EventID` e numeric. De aceea, pentru grupare, toate celelalte câmpuri primesc `.keyword`: `TargetUserName` devine `TargetUserName.keyword`.

**`native` vs `ecs`.** Proiectul suportă două scheme de nume de câmpuri:

- `native`: numele Windows originale (`SubjectUserName`, `Hostname`);
- `ecs` (Elastic Common Schema): nume standardizate (`user.name`, `host.name`).

Traducerea depinde de `logsource`-ul regulii, adică de jurnalul din care vine. De aceea, câmpurile se traduc **separat pentru fiecare regulă referențiată**, cu `logsource`-ul ei.

### 1.9 Planul: forma „compilată” a unei corelații

Un **plan** e un dicționar (salvat ca JSON) care conține **tot** ce trebuie pentru a evalua corelația:

- query-ul Lucene al fiecărei reguli atomice referențiate;
- câmpurile de grupare, deja traduse pentru fiecare regulă;
- condiția și fereastra de timp;
- pentru un copil corelație: **planul copilului, copiat în interiorul planului părintelui**.

Ideea e aceeași ca la planul de execuție al unei baze de date: munca grea (parsarea YAML-ului, găsirea regulilor, traducerea câmpurilor) se face **o singură dată**, la import. La rulare se citește doar planul.

Pentru că planul nu depinde de nimic din afară, părintele se poate evalua **chiar dacă regula copil e dezactivată** (`enabled = 0`). Copilul e atunci doar o dependență și nu dă alerte proprii.

### 1.10 Regulile care nu pot fi evaluate se salvează totuși

Când o regulă nu poate fi transformată în plan (referință greșită, ciclu, tip nesuportat), **e salvată oricum**, cu un câmp `skip_reason` în plan. Motivul: salvarea în baza de date (upsert) **nu șterge niciodată rânduri**. Dacă importul n-ar scrie regula, în baza de date ar rămâne versiunea ei **veche**, eventual greșită, iar motorul ar rula-o în continuare. Cu `skip_reason`, motorul știe că regula există și de ce nu o rulează.

### 1.11 Cum ajunge planul în SQLite

SQLite nu știe ce e un dicționar Python. De aceea:

- la scriere, dicționarul e transformat în **text JSON** cu `json.dumps(...)`;
- la citire, textul e transformat înapoi în dicționar cu `json.loads(...)`.

```
dict Python  --json.dumps-->  text în coloana correlation_plan  --json.loads-->  dict Python
```

---

## 2. Exemplul

### 2.1 Scenariul

Un atacator încearcă multe parole pentru același cont (brute force) și, în cele din urmă, reușește. Vrem o alertă când, **pentru același utilizator pe același calculator, în 10 minute**:

1. au existat cel puțin 5 logon-uri eșuate în 5 minute (`many_failed`), **și**
2. a existat un logon reușit (`success_logon`).

### 2.2 Fișierele

Exemplul are 5 fișiere:

```
rules/
├── failed_logon.yml                 regulă atomică: EventID 4625
├── success_logon.yml                regulă atomică: EventID 4624
└── correlation/
    ├── bf_then_success.yml          temporal: many_failed + success_logon
    ├── many_failed.yml              event_count: failed_logon de cel puțin 5 ori în 5 minute
    └── typo.yml                     temporal cu o greșeală de scriere: "many_faild"
```

`rules/failed_logon.yml`:

```yaml
title: Failed logon
id: 0d8e1f1c-0000-4000-8000-000000000001
name: failed_logon
logsource:
  product: windows
  service: security
detection:
  selection:
    EventID: 4625
  condition: selection
level: low
```

`rules/success_logon.yml`: la fel, cu `id: ...000000000002`, `name: success_logon`, `title: Successful logon` și `EventID: 4624`.

`rules/correlation/many_failed.yml`:

```yaml
title: Many failed logons
name: many_failed
correlation:
  type: event_count
  rules:
    - failed_logon
  group-by:
    - TargetUserName
    - Hostname
  timespan: 5m
  condition:
    gte: 5
level: medium
```

`rules/correlation/bf_then_success.yml`:

```yaml
title: Brute force followed by success
name: bf_then_success
correlation:
  type: temporal
  rules:
    - many_failed
    - success_logon
  group-by:
    - user
    - Hostname
  timespan: 10m
  aliases:
    user:
      many_failed: TargetUserName
      success_logon: SubjectUserName
level: high
```

`rules/correlation/typo.yml`: un `temporal` cu `rules: [many_faild, success_logon]` (lipsește un „e”) și `group-by: [Hostname]`.

### 2.3 Ce rezultă la import

Mesajul afișat de import:

```
imported: 5 (correlation: 3, correlation skipped: 1) | atomic skipped: 0 | load errors: 0
  skipped 1: unresolved reference: many_faild
```

| Regulă | Ce se salvează |
|---|---|
| `failed_logon`, `success_logon` | query Lucene; plan gol `{}` (nu sunt corelații) |
| `many_failed` | query-ul de agregare (ca înainte) + plan `event_count` |
| `bf_then_success` | plan `temporal`, cu planul lui `many_failed` copiat înăuntru |
| `typo_rule` | plan cu `skip_reason: "unresolved reference: many_faild"` |

---

## 3. Cum se citesc tipurile din Python

În cod, după numele unei variabile sau al unui parametru, apare uneori tipul ei, de exemplu `names: List[str]`. Python nu impune aceste tipuri; ele sunt doar **documentație** pentru cititor.

| Tip | Ce e | Exemplu de valoare |
|---|---|---|
| `str` | text | `"failed_logon"` |
| `int` | număr întreg | `600` |
| `bool` | adevărat / fals | `True`, `False` |
| `None` | „nimic”, lipsa unei valori | `None` |
| `Optional[str]` | un `str` **sau** `None` | `"abc"` sau `None` |
| `Any` | orice tip | |
| `List[str]` | listă (ordonată, modificabilă) de texte | `["user", "Hostname"]` |
| `List[int]` | listă de numere | `[0, 1]` |
| `Dict[str, int]` | dicționar: cheie text → valoare număr | `{"many_failed": 1, "typo_rule": 2}` |
| `Dict[str, Any]` | dicționar: cheie text → orice | `{"op": "gte", "count": 2}` |
| `Tuple[str, str]` | tuplu: pereche **fixă**, nemodificabilă | `("rules/x.yml", "ParserError: ...")` |
| `List[Tuple[str, str]]` | listă de perechi | `[("rules/a.yml", "ParserError: ..."), ("rules/b.yml", "...")]` |
| `List[Dict[str, Tuple[Any, Any]]]` | listă de dicționare, în care fiecare valoare e o pereche | `[{"a": (1, "x")}, {"b": (2, "y")}]` |

Alte construcții folosite în cod:

- **Obiecte.** `RuleRecord`, `SigmaRule`, `SigmaCorrelationRule` și `SigmaLogSource` **nu sunt dicționare**, ci obiecte cu câmpuri. Un câmp se citește cu punct: `record.title`, `rule.group_by`. Un dicționar se citește cu paranteze pătrate: `plan["type"]`.
- **`@dataclass`.** Python generează automat constructorul pentru o clasă care doar ține date (`RuleRecord`). Se creează așa: `RuleRecord(title="...", query_body={...}, ...)`.
- **`class` și `self`.** O clasă grupează date și funcțiile care lucrează cu ele (metode). În interiorul unei metode, `self` înseamnă „obiectul acesta”, iar `self.atomic_by_name` e un câmp al lui.
- **`raise`, `try` și `except`.** `raise ValueError("mesaj")` oprește funcția curentă și „aruncă” o eroare cu un mesaj. Eroarea urcă prin funcțiile care au apelat-o, până la primul `try: ... except ValueError as error:`, unde e prinsă. Acolo, `str(error)` e mesajul.
- **Recursivitatea.** O funcție se apelează pe ea însăși (`build_temporal_plan` pentru un copil `temporal`). Fiecare apel are propriile variabile.
- **`dict(plan)`.** Creează o **copie** a dicționarului. Modificarea copiei nu schimbă originalul.
- **`for x in lista`.** Parcurge elementele listei. `for cheie in dictionar` parcurge cheile; valoarea se ia cu `dictionar[cheie]`.
- **`dictionar.get("cheie")`.** Întoarce valoarea sau `None` dacă cheia lipsește, fără eroare. Spre deosebire de el, `dictionar["cheie"]` dă eroare dacă cheia lipsește.

---

## 4. Codul, pas cu pas

### 4.1 `rules_db.py`: coloana `correlation_plan`

**Câmpul din `RuleRecord`:**

```python
correlation_plan: Dict[str, Any] = field(default_factory=dict)
```

- **Tip:** dicționar.
- **Valoare implicită:** `{}`. `default_factory=dict` înseamnă că **fiecare** `RuleRecord` primește propriul dicționar gol, nu unul comun tuturor.

**Scrierea** (`to_db_params`), dicționar → text:

```python
"correlation_plan": json.dumps(self.correlation_plan, ensure_ascii=False),
```

**Citirea** (`from_row`), text → dicționar; coloana goală sau `NULL` devine `{}`:

```python
correlation_plan = json.loads(row["correlation_plan"]) if "correlation_plan" in keys and row["correlation_plan"] else {}
```

**Migrarea** (`init_db`). Pentru o bază existentă:
1. `PRAGMA table_info(rules)` dă lista coloanelor existente.
2. Dacă `correlation_plan` lipsește, se adaugă cu `ALTER TABLE rules ADD COLUMN correlation_plan TEXT`.
3. Rândurile vechi primesc `NULL`, citit apoi ca `{}`.

**Upsert.** La reimport, `correlation_plan = excluded.correlation_plan` înlocuiește planul vechi cu cel nou. `excluded` înseamnă „valorile pe care tocmai am încercat să le inserez”.

**Ce e efectiv în SQLite** (valori reale din exemplu):

| Regulă | Coloana `correlation_plan` (text) |
|---|---|
| `Failed logon` (atomică) | `{}` |
| `Rule with a typo` | `{"v": 1, "type": "temporal", "skip_reason": "unresolved reference: many_faild"}` |
| `Brute force followed by success` | `{"v": 1, "type": "temporal", "rule_id": "Brute force followed by success", "group_by": ["user", "Hostname"], "lookback": 600, "condition": {"op": "gte", "count": 2}, "generate": false, "refs": [...]}` |

După `from_row`, `record.correlation_plan` e din nou `dict`. În `to_db_params()` e `str`.

---

### 4.2 `import_rules.py`

#### 4.2.1 Privire de ansamblu: funcția `import_rules`

```
import_rules(rules_dir, schema, db_path)
 │
 ├─ pasul 1: import_atomic_rules()          -> records, atomic_by_name
 ├─ load_correlation_rules()                -> corr_rules
 ├─ construiește correlation_index_by_name
 ├─ pașii 2 și 3, pentru fiecare corelație non-temporal:
 │     event_count  -> import_event_count_rule()
 │     altceva      -> unsupported_rule_record()
 ├─ pasul 4, pentru fiecare temporal:
 │     import_temporal_rule()  (folosește ReferenceResolver)
 ├─ db.upsert_rules(records)                -> scrie tot în SQLite
 └─ afișează rezumatul (skipped_reasons)
```

**De ce două treceri prin corelații?** Fișierele sunt citite în ordine alfabetică:

```
corr_rules[0] = bf_then_success   (temporal)
corr_rules[1] = many_failed       (event_count)
corr_rules[2] = typo_rule         (temporal)
```

`bf_then_success` e **prima** în listă, dar are nevoie de planul lui `many_failed`, care e **a doua**. De aceea:
- prima trecere (pașii 2 și 3) construiește tot ce **nu** e `temporal`;
- a doua trecere (pasul 4) construiește regulile `temporal`, care pot folosi rezultatele primei treceri.

#### 4.2.2 Pasul 1: `import_atomic_rules(rules_dir, schema)`

**Primește:**
- `rules_dir`: `str`, folderul cu reguli;
- `schema`: `str`, `"native"` sau `"ecs"`.

**Întoarce 4 valori** deodată, ca tuplu. Apelul le desface în 4 variabile:

```python
records, atomic_by_name, skipped_atomic, errors = import_atomic_rules(rules_dir, schema)
```

| Variabilă | Tip | Ce conține |
|---|---|---|
| `records` | `List[RuleRecord]` | câte un rând de salvat pentru fiecare regulă atomică |
| `atomic_by_name` | `Dict[str, Dict[str, Any]]` | **fiecare nume** al unei reguli atomice → informațiile de care are nevoie o corelație |
| `skipped_atomic` | `int` | câte reguli nu au putut fi traduse |
| `errors` | `List[Tuple[str, str]]` | fișierele care n-au putut fi citite: `(cale, "TipEroare: mesaj")` |

**Cum funcționează:**

1. `load_rules(rules_dir)` citește toate fișierele YAML și întoarce:
   - `loaded`: `List[LoadedRule]`. Fiecare element are `.rule` (un obiect `SigmaRule`) și `.source_path`.
   - `errors`: `List[Tuple[str, str]]`. În exemplu e `[]`. Dacă un fișier ar fi stricat, ar arăta așa: `[("rules/rau.yml", "ParserError: ...")]`.

   Valoarea reală a lui `loaded`:
   ```
   [ LoadedRule(rule=<SigmaRule title='Failed logon' id=0d8e...001 name='failed_logon'>, source_path='rules/failed_logon.yml'),
     LoadedRule(rule=<SigmaRule title='Successful logon' id=0d8e...002 name='success_logon'>, source_path='rules/success_logon.yml') ]
   ```
   În realitate, `source_path` e calea completă a fișierului, de exemplu `C:\...\rules\failed_logon.yml`. Aici e scurtată ca să fie ușor de citit.

2. Pentru fiecare regulă:
   1. **`translate_atomic_rule(...)`** dă `body`, query-ul OpenSearch complet. Dacă întoarce `None`, regula nu poate fi tradusă: `skipped += 1` și se trece la următoarea (`continue`).
   2. **`lucene`** e extras din `body`: `body["query"]["bool"]["filter"][0]["query_string"]["query"]`, adică `'Channel:("Security") AND (EventID:4625)'`.
   3. **`rule_id`** e id-ul regulii; dacă nu are, se ia name-ul; altfel, numele fișierului.
   4. **Se construiește un `RuleRecord`** și se adaugă în `records`. Valoarea reală a lui `records[0]`:
      ```
      title            = "Failed logon"
      rule_id          = "0d8e1f1c-0000-4000-8000-000000000001"
      rule_type        = "atomic"
      level            = "low"
      query_body       = {"size": 500, "query": {"bool": {"filter": [{"query_string": {
                            "query": "Channel:(\"Security\") AND (EventID:4625)",
                            "analyze_wildcard": true, "default_operator": "AND"}}]}}}
      lucene_query     = "Channel:(\"Security\") AND (EventID:4625)"
      target_channels  = ["Security"]
      target_event_ids = [4625]
      correlation_plan = {}
      enabled          = 0
      ```
   5. **Se reține regula sub fiecare nume al ei.** Se construiește **un singur** dicționar `info`, pus în `atomic_by_name` sub toate numele date de `rule_names(...)`.

**`rule_names(rule, source_path)`** pune toate numele unei reguli într-o listă, cu litere mici:

```
rule_names(failed_logon, "rules/failed_logon.yml")
  candidates = [id, name, title, numele fișierului]
             = ["0d8e1f1c-...-000000000001", "failed_logon", "Failed logon", "failed_logon"]
  rezultat   = ["0d8e1f1c-...-000000000001", "failed_logon", "failed logon", "failed_logon"]
```

**Valoarea reală a lui `atomic_by_name`**, cu 6 chei: 3 nume × 2 reguli. Numele fișierului coincide cu name-ul, deci nu apare separat.

```
{
  "0d8e1f1c-0000-4000-8000-000000000001": {"kind": "atomic", "rule_id": "0d8e1f1c-0000-4000-8000-000000000001",
                                           "query": "Channel:(\"Security\") AND (EventID:4625)",
                                           "logsource": <SigmaLogSource product=windows service=security>},
  "failed_logon":                         { ...același dicționar... },
  "failed logon":                         { ...același dicționar... },
  "0d8e1f1c-0000-4000-8000-000000000002": {"kind": "atomic", "rule_id": "0d8e1f1c-0000-4000-8000-000000000002",
                                           "query": "Channel:(\"Security\") AND (EventID:4624)",
                                           "logsource": <SigmaLogSource ...>},
  "success_logon":                        { ...același dicționar... },
  "successful logon":                     { ...același dicționar... }
}
```

„Același dicționar” e literal: toate cheile unei reguli arată spre **același obiect** în memorie (verificat: `atomic_by_name["failed_logon"] is atomic_by_name["failed logon"]` dă `True`).

`logsource` e un obiect `SigmaLogSource`, nu text. E păstrat ca să se poată traduce câmpurile în schema `ecs`.

#### 4.2.3 Corelațiile: `corr_rules` și `correlation_index_by_name`

`load_correlation_rules(...)` întoarce `corr_rules: List[SigmaCorrelationRule]`. Câmpurile importante, cu valori reale:

| Poziție | `title` | `name` | `id` | `type` | `rules` | `group_by` | `timespan.seconds` | `condition` | `aliases` |
|---|---|---|---|---|---|---|---|---|---|
| 0 | Brute force followed by success | bf_then_success | `None` | TEMPORAL | `[many_failed, success_logon]` | `[user, Hostname]` | 600 | GTE 2 (pus de pySigma) | `{user: {many_failed: TargetUserName, success_logon: SubjectUserName}}` |
| 1 | Many failed logons | many_failed | `None` | EVENT_COUNT | `[failed_logon]` | `[TargetUserName, Hostname]` | 300 | GTE 5 | `{}` |
| 2 | Rule with a typo | typo_rule | `None` | TEMPORAL | `[many_faild, success_logon]` | `[Hostname]` | 600 | GTE 2 | `{}` |

`correlation_index_by_name` e de tip `Dict[str, int]`: **fiecare nume** al unei corelații → **poziția** ei în `corr_rules`. Valoarea reală:

```
{
  "bf_then_success": 0,
  "brute force followed by success": 0,
  "many_failed": 1,
  "many failed logons": 1,
  "typo_rule": 2,
  "rule with a typo": 2,
  "typo": 2              <- numele fișierului typo.yml
}
```

`corr_records` e de tip `Dict[int, RuleRecord]`: poziția → rândul de salvat. Se umple pe parcurs. După pașii 2 și 3 conține doar `{1: <RuleRecord many_failed>}`; după pasul 4 conține toate cele 3 poziții.

#### 4.2.4 Pasul 2: `import_event_count_rule(cr, schema, atomic_by_name, correlation_index_by_name)`

**Primește:**
- `cr`: regula `event_count` (`SigmaCorrelationRule`);
- `schema`: `"native"` sau `"ecs"`;
- `atomic_by_name`: dicționarul de la pasul 1;
- `correlation_index_by_name`: dicționarul de mai sus.

**Întoarce:** un `RuleRecord`.

**Variabilele locale, pentru `many_failed`** (valori reale):

| Variabilă | Tip | Ce reține | Valoare |
|---|---|---|---|
| `ref_rules` | `List[str]` | numele scrise în YAML | `["failed_logon"]` |
| `ref_queries` | `List[str]` | query-urile regulilor găsite | `['Channel:("Security") AND (EventID:4625)']` |
| `ref_logsource` | `SigmaLogSource` sau `None` | jurnalul primei reguli găsite | `<SigmaLogSource windows/security>` |
| `unresolved` | `List[str]` | nume care nu există | `[]` |
| `correlation_refs` | `List[str]` | nume care sunt alte corelații | `[]` |

**Pașii:**

1. Pentru fiecare nume din `reference_names(cr)`, adică `["failed_logon"]`:
   - numele e adăugat în `ref_rules`, o singură dată;
   - dacă nu e o regulă atomică, merge în `correlation_refs` (dacă e o corelație) sau în `unresolved` (dacă nu e nimic);
   - altfel, query-ul ei se adaugă în `ref_queries` (doar dacă nu e deja acolo), iar `logsource`-ul ei devine `ref_logsource` (doar pentru prima regulă găsită).
2. Dacă `correlation_refs` nu e goală, regula e **sărită**: un `event_count` peste o corelație ar trebui să numere potrivirile acelei corelații, nu evenimente, iar asta nu e suportat.
3. Dacă `ref_queries` e goală, regula e **sărită**. Înainte, o astfel de regulă era salvată fără filtru și ar fi numărat **toate** evenimentele din fereastră.
4. Mai multe query-uri se unesc cu `OR`. Aici e unul singur: `ref_query = 'Channel:("Security") AND (EventID:4625)'`.
5. `translate_correlation_rule(...)` produce `body`, query-ul de agregare (ca până acum). Valoarea reală:
   ```
   {"size": 0,
    "query": {"bool": {"filter": [{"query_string": {"query": "Channel:(\"Security\") AND (EventID:4625)",
                                                     "analyze_wildcard": true, "default_operator": "AND"}}]}},
    "aggs": {"correlation_buckets": {"multi_terms": {
                "terms": [{"field": "TargetUserName.keyword"}, {"field": "Hostname.keyword"}],
                "size": 1000,
                "min_doc_count": 5}}}}
   ```
   `min_doc_count: 5` înseamnă că OpenSearch întoarce doar grupurile cu cel puțin 5 evenimente.
6. `build_event_count_plan(...)` produce planul (detalii în secțiunea 4.3.8).
   Pașii 5 și 6 sunt într-un `try`: o eroare în oricare dintre ei produce un rând sărit, cu `skip_reason = "event_count import error: <mesaj>"`.
7. `correlation_record(...)` produce `RuleRecord`-ul, căruia i se pune `lucene_query = ref_query`.

**Rezultatul real** (coloanele relevante):

```
rule_id          = "Many failed logons"     <- nu are id, deci se folosește title
group_fields     = ["TargetUserName", "Hostname"]
threshold_count  = 5
timespan_seconds = 300
ref_rules        = ["failed_logon"]
query_body       = body-ul de la punctul 5
correlation_plan = planul event_count (secțiunea 4.3.8)
```

#### 4.2.5 Pasul 3: `unsupported_rule_record(cr, schema)`

Pentru `value_count`, `temporal_ordered` și orice alt tip nesuportat. Întoarce un `RuleRecord` al cărui plan conține doar tipul și motivul. Exemplu:

```
{"v": 1, "type": "value_count", "skip_reason": "unsupported correlation type: value_count"}
```

#### 4.2.6 `correlation_record(cr, schema, body, plan, skip_reason, refs)`

Construiește rândul unei corelații. Parametrii care lipsesc au valoarea `None`:

1. **`count`** e pragul din condiție. O condiție extinsă (`and`/`or`/`not`) nu are prag, deci folosește 1.
2. **`stored_plan`:**
   - dacă există `plan`, e o **copie** a lui, `dict(plan)`. Fără copie, adăugarea lui `skip_reason` ar modifica și planul inclus în altă regulă;
   - dacă nu există plan, e `{"v": 1, "type": "<tip>"}`.
3. **`skip_reason`**, dacă există, e adăugat în `stored_plan`.
4. Câmpurile lipsă primesc valori goale: `body` devine `{}`, iar `refs` devine `[]`.
5. Se întoarce `RuleRecord(...)`, cu `rule_type="correlation"` și `enabled=0`. La salvare, `enabled` al regulilor existente e păstrat.

#### 4.2.7 Clasa `ReferenceResolver`

Răspunde la întrebarea „la ce regulă se referă numele acesta?”. E o clasă doar ca să țină împreună dicționarele de care are nevoie.

**Câmpurile** (setate în `__init__`):

| Câmp | Tip | Ce e |
|---|---|---|
| `self.atomic_by_name` | `Dict[str, Dict]` | de la pasul 1 |
| `self.corr_rules` | `List[SigmaCorrelationRule]` | toate corelațiile |
| `self.correlation_index_by_name` | `Dict[str, int]` | nume → poziție |
| `self.corr_records` | `Dict[int, RuleRecord]` | poziție → rând (se umple pe parcurs) |

**Metoda `lookup(name)`** întoarce `None` sau un dicționar:

1. Se normalizează numele: fără spații la capete și cu litere mici.
2. Dacă e o regulă **atomică**, se întoarce direct `atomic_by_name[nume]`. Regulile atomice sunt căutate primele.
3. Dacă nu e nici corelație, se întoarce `None`.
4. Altfel se construiește un răspuns pentru corelație. Dacă acea corelație a fost deja importată, răspunsul primește planul ei sau motivul pentru care a fost sărită.

**Răspunsuri reale:**

```
lookup("success_logon") ->
  {"kind": "atomic", "rule_id": "0d8e1f1c-0000-4000-8000-000000000002",
   "query": "Channel:(\"Security\") AND (EventID:4624)", "logsource": <SigmaLogSource ...>}

lookup("many_failed") ->
  {"kind": "correlation", "rule_id": "Many failed logons",
   "sigma_rule": <SigmaCorrelationRule 'Many failed logons'>,
   "plan": {...planul event_count...}}

lookup("many_faild") ->
  None
```

Dacă `many_failed` ar fi fost sărită, răspunsul ar fi avut `"plan": None` și `"skip_reason": "<motivul>"`.

#### 4.2.8 Pasul 4: `import_temporal_rule(cr, schema, resolver)`

```python
try:
    plan = build_temporal_plan(cr, resolver, schema)
except ValueError as error:          # o problemă a regulii
    return correlation_record(cr, schema, skip_reason=str(error), refs=refs)
except Exception as error:           # o eroare neașteptată (bug)
    return correlation_record(cr, schema, skip_reason="temporal import error: " + repr(error), refs=refs)
return correlation_record(cr, schema, plan=plan, refs=refs)
```

- Pentru `bf_then_success`, `build_temporal_plan` reușește, iar rândul primește planul (secțiunea 4.3.7).
- Pentru `typo_rule`, `build_temporal_plan` aruncă `ValueError("unresolved reference: many_faild")`. Eroarea e prinsă de `except ValueError`, iar rândul primește:
  ```
  query_body       = {}
  threshold_count  = 2
  correlation_plan = {"v": 1, "type": "temporal", "skip_reason": "unresolved reference: many_faild"}
  ```

#### 4.2.9 Salvarea și rezumatul

- Toate rândurile corelațiilor se adaugă la `records`, în ordinea fișierelor, iar `db.upsert_rules(records, preserve_enabled=True)` le scrie.
- `skipped_reasons` e de tip `Dict[str, int]`: motiv → câte reguli. În exemplu e `{"unresolved reference: many_faild": 1}`.
- `corr_skipped` e suma valorilor, adică 1.

---

### 4.3 `correlation_plan.py`

#### 4.3.1 Constantele

| Nume | Valoare | Rol |
|---|---|---|
| `PLAN_VERSION` | `1` | versiunea formatului planului; se mărește când formatul se schimbă |
| `MAX_CORRELATION_DEPTH` | `4` | câte niveluri poate avea un lanț de corelații |
| `NUMERIC_FIELDS` | `["eventid"]` | câmpurile numerice, care nu primesc `.keyword` |

`CorrelationCycleError` e un fel special de `ValueError`, folosit doar pentru cicluri, ca să poată fi recunoscut separat (secțiunea 4.3.7).

#### 4.3.2 Funcții ajutătoare mici

| Funcție | Primește | Întoarce | Exemplu |
|---|---|---|---|
| `normalize(value)` | orice | `str` cu litere mici, fără spații la capete | `"  Failed_Logon "` → `"failed_logon"` |
| `correlation_rule_id(rule)` | `SigmaCorrelationRule` | id-ul sau, dacă nu există, title-ul | many_failed → `"Many failed logons"` |
| `reference_names(rule)` | `SigmaCorrelationRule` | `List[str]` cu numele de sub `rules:` | bf_then_success → `["many_failed", "success_logon"]` |
| `condition_is_met(op, matched, count)` | `str`, `int`, `int` | `bool` | `("gte", 2, 2)` → `True`; `("gte", 1, 2)` → `False` |
| `rule_key(found)` | un răspuns al lui `lookup` | `str` | `"correlation:many failed logons"`, `"atomic:0d8e1f1c-0000-4000-8000-000000000002"` |

`reference_names` întoarce `[]` când `rule.rules` e `None`. pySigma pune `None` pentru regulile cu condiție extinsă.

#### 4.3.3 Câmpurile de grupare: `aggregation_field` și `mapped_group_fields`

**`aggregation_field(field_name)`** decide numele folosit la grupare:

| Intrare | Ieșire | De ce |
|---|---|---|
| `"Hostname"` | `"Hostname.keyword"` | text, deci are nevoie de `.keyword` |
| `"EventID"` | `"EventID"` | numeric |
| `"Hostname.keyword"` | `"Hostname.keyword"` | are deja sufixul |

**`mapped_group_fields(fields, schema, logsource)`** primește o listă de nume Sigma și întoarce numele de grupare din index. Pentru fiecare câmp:
1. `map_field(...)` îl traduce în schema cerută;
2. `aggregation_field(...)` adaugă `.keyword` unde e nevoie.

Valori reale pentru `["SubjectUserName", "Hostname"]`, cu `logsource`-ul lui `success_logon`:

```
native -> ["SubjectUserName.keyword", "Hostname.keyword"]
ecs    -> ["user.name.keyword", "host.name.keyword"]
```

#### 4.3.4 `aliases_for_reference(rule, ref_key, resolver)`

**Primește:** corelația, cheia **unei** reguli referențiate și resolver-ul.
**Întoarce:** `Dict[str, str]`, alias → câmpul real, **doar pentru acea regulă**.

**Cum arată `rule.aliases` în memorie** pentru `bf_then_success`. Sunt obiecte pySigma, nu dicționare simple:

```
rule.aliases                       : SigmaCorrelationFieldAliases
rule.aliases.aliases               : Dict[str, SigmaCorrelationFieldAlias]
    {"user": SigmaCorrelationFieldAlias(
                alias="user",
                mapping={SigmaRuleReference("many_failed"):   "TargetUserName",
                         SigmaRuleReference("success_logon"): "SubjectUserName"})}
```

Cheile din `mapping` sunt obiecte `SigmaRuleReference`; numele scris în YAML e în `.reference`.

**Parcurgerea pentru `ref_key = "correlation:many failed logons"`:**

```
alias_name = "user"
   rule_reference = SigmaRuleReference("many_failed"),   field_name = "TargetUserName"
      lookup("many_failed")   -> cheia "correlation:many failed logons"  == ref_key  -> result["user"] = "TargetUserName"
   rule_reference = SigmaRuleReference("success_logon"), field_name = "SubjectUserName"
      lookup("success_logon") -> cheia "atomic:0d8e...002"                != ref_key  -> sărit
rezultat: {"user": "TargetUserName"}
```

Pentru `success_logon`, rezultatul real e `{"user": "SubjectUserName"}`.

Numele din alias se compară după **cheia regulii**, nu după text. Un alias scris cu id-ul regulii se potrivește deci și când `rules:` folosește name-ul.

#### 4.3.5 `source_fields_for_reference(rule, group_by, ref_key, resolver)`

Pentru fiecare câmp din `group_by`, întoarce câmpul real în evenimentele **unei** reguli: alias-ul, dacă există, altfel chiar numele din `group_by`.

```
group_by = ["user", "Hostname"]
pentru many_failed   (alias_map {"user": "TargetUserName"})  -> ["TargetUserName", "Hostname"]
pentru success_logon (alias_map {"user": "SubjectUserName"}) -> ["SubjectUserName", "Hostname"]
```

`Hostname` nu are alias, deci rămâne `Hostname`.

#### 4.3.6 `projection_to_parent(parent_fields, child_group_by, child_name)`

Întoarce `List[int]`: pentru fiecare câmp al părintelui, poziția lui în cheia copilului (teoria în secțiunea 1.7).

```
parent_fields  = ["TargetUserName", "Hostname"]   (câmpurile părintelui, după alias, pentru many_failed)
child_group_by = ["TargetUserName", "Hostname"]   (group-by-ul lui many_failed)
   "TargetUserName" e pe poziția 0
   "Hostname"       e pe poziția 1
rezultat: [0, 1]
```

Dacă un câmp al părintelui lipsește la copil, funcția aruncă:

```
ValueError("group-by incompatible for dependency many_failed: 'TargetSid' is not in child group-by ['TargetUserName', 'Hostname']")
```

#### 4.3.7 `build_temporal_plan(rule, resolver, schema, depth=1, stack=None)`

**Primește:**
- `rule`: regula `temporal`;
- `resolver`: un `ReferenceResolver`;
- `schema`: `"native"` sau `"ecs"`;
- `depth`: nivelul de adâncime, 1 pentru regula de sus;
- `stack`: `List[str]`, regulile aflate în construcție.

**Întoarce:** planul, `Dict[str, Any]`. Dacă ceva nu e în regulă, aruncă `ValueError`.

**Parcurgerea reală pentru `bf_then_success`:**

```
stack   = []                                   (era None, devine listă goală)
rule_id = "Brute force followed by success"

1. verificări pe regulă
   rule_id în stack?          nu
   depth (1) > 4?             nu
   tipul e TEMPORAL?          da
   cond     = {"op": "gte", "count": 2}        (condition_of)
   group_by = ["user", "Hostname"]

2. câte o intrare pentru fiecare regulă referențiată
   refs = [], used_keys = []

   name = "many_failed"
      found = {"kind": "correlation", "rule_id": "Many failed logons", "sigma_rule": ..., "plan": {...}}
      key   = "correlation:many failed logons"           -> nu e în used_keys, se adaugă
      found are skip_reason?                             nu
      source_fields = ["TargetUserName", "Hostname"]
      kind == "correlation" -> child_stack = ["Brute force followed by success"]
         correlation_reference(...):
            copilul e EVENT_COUNT -> child_plan = found["plan"]
            projection = [0, 1]
      refs = [ {"kind": "correlation", "rule_id": "Many failed logons", "project": [0, 1], "plan": {...}} ]

   name = "success_logon"
      found = {"kind": "atomic", "rule_id": "0d8e...002", "query": "...4624...", "logsource": ...}
      key   = "atomic:0d8e1f1c-0000-4000-8000-000000000002"
      source_fields = ["SubjectUserName", "Hostname"]
      kind == "atomic" -> atomic_reference(...)
      refs = [ ...cea de mai sus..., {"kind": "atomic", ..., "fields": ["SubjectUserName.keyword", "Hostname.keyword"], ...} ]

3. verificări pe regula întreagă
   len(refs) == 0?                          nu (2)
   check_condition_can_be_met(gte 2, 2):    matched=1 -> 1>=2 fals; matched=2 -> 2>=2 adevărat -> OK
   lookback = 600
```

**Planul real rezultat:**

```json
{
  "v": 1,
  "type": "temporal",
  "rule_id": "Brute force followed by success",
  "group_by": ["user", "Hostname"],
  "lookback": 600,
  "condition": {"op": "gte", "count": 2},
  "generate": false,
  "refs": [
    {
      "kind": "correlation",
      "rule_id": "Many failed logons",
      "project": [0, 1],
      "plan": {
        "v": 1,
        "type": "event_count",
        "rule_id": "Many failed logons",
        "group_by": ["TargetUserName", "Hostname"],
        "fields": ["TargetUserName.keyword", "Hostname.keyword"],
        "query": "Channel:(\"Security\") AND (EventID:4625)",
        "lookback": 300,
        "condition": {"op": "gte", "count": 5}
      }
    },
    {
      "kind": "atomic",
      "rule_id": "0d8e1f1c-0000-4000-8000-000000000002",
      "query": "Channel:(\"Security\") AND (EventID:4624)",
      "fields": ["SubjectUserName.keyword", "Hostname.keyword"],
      "source_fields": ["SubjectUserName", "Hostname"]
    }
  ]
}
```

**Ce înseamnă fiecare câmp:**

| Câmp | Ce e |
|---|---|
| `v` | versiunea formatului |
| `type` | tipul corelației |
| `rule_id` | identificatorul regulii, ca în coloana `rule_id` |
| `group_by` | numele de grupare din YAML (inclusiv alias-uri ca `user`) |
| `lookback` | `timespan` în secunde. La rulare, fereastra va fi max(lookback, intervalul scheduler-ului) |
| `condition` | operatorul și pragul |
| `generate` | doar informativ: aici, o regulă alertează individual dacă are `enabled = 1` |
| `refs` | câte o intrare pentru fiecare regulă referențiată distinctă |
| `refs[].kind` | `"atomic"` sau `"correlation"` |
| `refs[].query` (atomic) | query-ul Lucene al regulii |
| `refs[].fields` (atomic) | câmpurile de grupare din index, în ordinea lui `group_by` |
| `refs[].source_fields` (atomic) | aceleași câmpuri înainte de traducere (pentru citire și depanare) |
| `refs[].project` (correlation) | proiecția cheii copilului pe cheia părintelui |
| `refs[].plan` (correlation) | planul complet al copilului, copiat |

**Parcurgerea pentru `typo_rule`:**

```
name = "many_faild"
   found = lookup("many_faild") = None
   raise ValueError("unresolved reference: many_faild")     <- funcția se oprește aici
```

Eroarea ajunge în `import_temporal_rule` (secțiunea 4.2.8), unde devine `skip_reason`.

**Parcurgerea unui ciclu.** Fie A cu `rules: [B, ...]` și B cu `rules: [A, ...]`, ambele `temporal`:

```
build_temporal_plan(A, stack=[])                        rule_id "A" nu e în []
   name "B" -> corelație temporal
   correlation_reference(..., child_stack=["A"])
      build_temporal_plan(B, depth=2, stack=["A"])      rule_id "B" nu e în ["A"]
         name "A" -> corelație temporal
         correlation_reference(..., child_stack=["A", "B"])
            build_temporal_plan(A, depth=3, stack=["A", "B"])
               rule_id "A" ESTE în ["A", "B"]
               raise CorrelationCycleError("correlation cycle: A -> B -> A")
            except CorrelationCycleError: raise        <- dat mai departe neschimbat
      except CorrelationCycleError: raise              <- și la nivelul de deasupra, tot neschimbat
import_temporal_rule: except ValueError                <- CorrelationCycleError e tot un ValueError, deci e prins aici
   skip_reason = "correlation cycle: A -> B -> A"
```

Listele `stack` din schema de mai sus sunt cele reale, înregistrate la rulare: `(A, 1, [])`, `(B, 2, ["A"])`, `(A, 3, ["A", "B"])`.

Mai târziu, la importul lui B, `lookup("A")` găsește A deja sărită, deci B primește:

```
"depends on skipped rule A: correlation cycle: A -> B -> A"
```

**De ce `CorrelationCycleError` e separat.** Celelalte erori ale unui copil primesc un prefix, de exemplu `"depends on X: <mesaj>"`. Mesajul unui ciclu arată deja tot drumul; cu prefixe ar deveni `"depends on B: depends on A: correlation cycle ..."`.

**Referințe duplicate.** Cu `rules: [failed_logon, 0d8e1f1c-...-000000000001]`, ambele nume dau aceeași cheie. A doua e sărită (`continue`), deci rămâne 1 regulă. pySigma a pus implicit `gte 2`, iar `check_condition_can_be_met` aruncă:

```
"condition gte 2 can never be met with 1 distinct referenced rules"
```

#### 4.3.8 `build_event_count_plan(rule, query_body, group_fields, lookback)`

Construiește planul unei reguli `event_count` **din `query_body`-ul deja calculat**. Planul folosește exact același query și aceleași câmpuri, deci regula numără la fel singură și ca dependență.

```
filters = query_body["query"]["bool"]["filter"]
        = [ {"query_string": {"query": "Channel:(\"Security\") AND (EventID:4625)", ...}} ]
   primul filtru cu "query_string" -> query = "Channel:(\"Security\") AND (EventID:4625)"
   (dacă nu există query -> ValueError: altfel s-ar număra toate evenimentele)

aggregation = query_body["aggs"]["correlation_buckets"]
            = {"multi_terms": {"terms": [{"field": "TargetUserName.keyword"}, {"field": "Hostname.keyword"}], ...}}
   "multi_terms" -> fields = ["TargetUserName.keyword", "Hostname.keyword"]
   ("terms" -> un singur câmp; nimic din acestea -> fields = [], fără group-by)
```

**Planul real rezultat:**

```json
{
  "v": 1,
  "type": "event_count",
  "rule_id": "Many failed logons",
  "group_by": ["TargetUserName", "Hostname"],
  "fields": ["TargetUserName.keyword", "Hostname.keyword"],
  "query": "Channel:(\"Security\") AND (EventID:4625)",
  "lookback": 300,
  "condition": {"op": "gte", "count": 5}
}
```

---

## 5. Ce face motorul acum cu planurile

În `main.py`, în `run_window`, regulile de corelație sunt filtrate astfel (în cod e un singur rând; aici e rupt pe mai multe linii):

```python
event_count_rules = [
    r for r in correlation_rules
    if r.correlation_plan.get("type", "event_count") == "event_count"
    and not r.correlation_plan.get("skip_reason")
]
```

- **Rândurile vechi**, cu plan `{}`, nu au `type`, deci sunt tratate ca `event_count` și rulează ca înainte.
- **Regulile `event_count` importate acum** rulează exact ca înainte, cu același `query_body`.
- **Regulile cu `skip_reason`** nu rulează.
- **Regulile `temporal`** sunt salvate cu plan, dar **nu sunt evaluate încă**. Evaluarea la rulare e etapa următoare.
