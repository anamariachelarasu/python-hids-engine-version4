# Grupare fără diferențe de litere mari/mici: pasul 2, gruparea pe `.lower`

**Pasul 1** a adăugat subcâmpul `<câmp>.lower`: valoarea în litere mici, creată de index template. **Pasul 2** face ca toate corelațiile să **grupeze** pe acest subcâmp, în loc de `.keyword`.

---

## 1. Teoria

### 1.1 Unde intervine numele câmpului de grupare
O corelație grupează evenimentele după câmpurile din `group-by`. OpenSearch poate grupa (`terms`, `multi_terms`, `composite`) doar pe un câmp `keyword` sau numeric, nu pe unul `text`. De aceea numele din YAML trebuie transformat în numele unui subcâmp:

| Tip de regulă | Unde se calculează numele | Ce se salvează în `rules.db` |
|---|---|---|
| `event_count` | `translator.translate_correlation_rule` | `query_body` (agregarea `terms` / `multi_terms`) |
| `temporal` | `correlation_plan.mapped_group_fields`, pentru fiecare regulă referită | `correlation_plan.refs[i].fields` |
| `value_count` | `correlation_plan.mapped_group_fields` | `correlation_plan.fields` și `count_field` |

Înainte, aceste locuri adăugau `.keyword` fiecare **separat**, cu reguli ușor diferite: `translator.py` adăuga `.keyword` și la `EventID`, care e numeric și nu are subcâmpuri. Acum toate folosesc **o singură funcție**.

### 1.2 Planurile se calculează la import
Numele câmpurilor sunt scrise în `rules.db` la import. Codul nou se aplică deci **doar regulilor importate de acum înainte**. Baza `data/rules.db` actuală are încă `.keyword` și funcționează exact ca înainte.

Ordinea pașilor rămasă e obligatorie:
1. **pasul 4** adaugă `.lower` în `windows-events` (migrare);
2. **pasul 5** reimportă regulile, iar planurile primesc `.lower`.

Un reimport **înainte** de migrare ar face agregările să caute un câmp care nu există. OpenSearch nu dă eroare în acest caz, ci întoarce zero grupuri, deci corelațiile ar înceta să alerteze fără niciun mesaj.

---

## 2. Codul

### 2.1 `modules/parser/translator.py`: regula unică

```python
GROUPING_SUBFIELD = "lower"
NUMERIC_FIELDS = ["eventid"]

def grouping_field(index_field: str) -> str:
    suffix = "." + GROUPING_SUBFIELD
    if index_field.endswith(suffix):
        return index_field                                   #deja corect
    if index_field.endswith(".keyword"):
        index_field = index_field[: -len(".keyword")]       #subcâmpul exact -> numele de bază
    if index_field.strip().lower() in NUMERIC_FIELDS:
        return index_field                                   #numeric: fără subcâmp
    return index_field + suffix
```

Valori reale:

| Intrare | Rezultat |
|---|---|
| `TargetImage` | `TargetImage.lower` |
| `host.name` (schema ECS) | `host.name.lower` |
| `TargetImage.keyword` | `TargetImage.lower` |
| `EventID` | `EventID` |
| `TargetUserName.lower` | `TargetUserName.lower` |

`is_keyword_field(name)` răspunde dacă un câmp e keyword (`.keyword` sau `.lower`). Îl folosește `value_count`, vezi 2.4.

### 2.2 `translator.py`: agregarea `event_count`
Înainte:
```python
if not mapped.endswith(".keyword"):
    final_field = mapped + ".keyword"
```
Acum:
```python
terms_list.append({"field": grouping_field(mapped)})
```

### 2.3 `modules/parser/correlation_plan.py`
`aggregation_field(name)` doar apelează `grouping_field(name)`. `NUMERIC_FIELDS` a fost mutat în `translator.py`, ca regula să fie într-un singur loc. `mapped_group_fields`, folosită de `temporal` și `value_count`, nu s-a schimbat: trece în continuare prin `aggregation_field`.

### 2.4 `modules/parser/value_count.py`
Excluderea valorii goale (`must_not: term ""`) se aplica doar câmpurilor `.keyword`. Acum se aplică oricărui câmp keyword, prin `is_keyword_field(count_field)`. Planurile vechi (`.keyword`) și cele noi (`.lower`) funcționează la fel.

---

## 3. Testul (valori reale)

Index temporar `hids-test-step2-events`, creat cu templateul de la pasul 1, cu cele 90 de evenimente ale setului de validare (`data/validation/temporal`). Aceleași reguli au fost importate de două ori, în baze temporare: o dată cu gruparea pe `.keyword` (cum era) și o dată pe `.lower`. Pentru fiecare variantă, `main.run_window` a fost rulat pe toată ziua (891 de ferestre, 07:50–22:40). Alertele au rămas în memorie, iar `rules.db` și `hids-alerts` nu au fost atinse.

**Câmpurile din planuri:**

```
                              înainte (.keyword)                                  acum (.lower)
event_count Many failed logons  ['TargetUserName.keyword', 'Hostname.keyword']    ['TargetUserName.lower', 'Hostname.lower']
value_count Many accounts ...   ['Hostname.keyword'], count TargetUserName.keyword ['Hostname.lower'], count TargetUserName.lower
```

În regulile temporale (`refs[i].fields`):

```
Failed logon followed by privileged logon
   atomic  ...a001   ['TargetUserName.lower', 'Hostname.lower']
   atomic  ...a002   ['SubjectUserName.lower', 'Hostname.lower']
Brute force, privileged logon and log cleared on host
   correlation Brute force followed by privileged logon
     correlation Many failed logons          (câmpurile vin din planul copilului: .lower)
     atomic  ...a002   ['SubjectUserName.lower', 'Hostname.lower']
   atomic  ...a005   ['Hostname.lower']
```

**Ziua întreagă:**

```
correlation alerts before: 28 | now: 28 | failures before: 0 | now: 0
per rule now: Failed logon followed by privileged logon 10, Many failed logons 7,
              Brute force followed by privileged logon 6, Account tampering on host 3,
              Brute force, privileged logon and log cleared on host 2
identical after lowering the displayed values: True
example alert now: ('08:05', 'Failed logon followed by privileged logon', '{"Hostname": "ws01", "user": "alice"}', 3)
```

Ce arată:
- **aceleași 28 de alerte**, la aceleași ore, cu aceleași numărători, și 0 eșecuri. Setul nu conține variante de scriere la `event_count`, deci rezultatul trebuia să fie identic, iar asta confirmă că schimbarea nu strică nimic;
- regulile temporale normalizau deja în Python (`normalized_key`), deci pentru ele rezultatul e același; acum normalizarea se face și în OpenSearch;
- **valorile afișate sunt acum cu litere mici** (`ws01`, `alice`), pentru că OpenSearch întoarce cheia din `.lower`. Asta se rezolvă la **pasul 3**;
- indexul și templateul temporar au fost șterse.

Efectul real (`System32` + `system32` = un singur grup, 1132 + 98 = 1230) se va vedea pe APT29 după pașii 4 și 5.

---

## 4. Ce mai trebuie actualizat (în `random_files/`)
- `validate_temporal.py`: `MemorySearch` (modul offline) și `prepare_opensearch` trebuie să cunoască `.lower`, iar indexul de validare trebuie creat cu templateul.
- `test_value_count_import.py` (linia 83) așteaptă `host.name.keyword`; acum rezultatul e `host.name.lower`.
