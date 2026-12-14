# Grupare fără diferențe de litere mari/mici: pasul 1, index template-ul pentru evenimente

**Problema.** OpenSearch grupează `event_count` după `<câmp>.keyword`, care păstrează valoarea exact cum e scrisă. `C:\windows\System32\svchost.exe` și `C:\windows\system32\svchost.exe` devin două grupuri, cu numărători separate. Pe Windows ele sunt același fișier.

**Soluția aleasă** (folosită de Elastic Security prin câmpurile `.caseless`): normalizarea **la indexare**. Fiecare câmp text primește un subcâmp `.lower`, în care valoarea e salvată cu litere mici. Agregările vor grupa pe `.lower`.

Planul are 5 pași. Acesta e **pasul 1**: crearea index template-ului. Pașii următori sunt: gruparea pe `.lower` (2), afișarea scrierii originale (3), migrarea datelor existente (4) și reimportul regulilor (5).

---

## 1. Teoria

### 1.1 Mapping dinamic: ce face OpenSearch acum
Când un câmp apare prima dată, OpenSearch îi alege singur tipul (*dynamic mapping*). Pentru orice text, mapping-ul implicit e (valoare reală din `windows-events`):

```json
"SourceImage": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}
```

| Câmp | Tip | La ce folosește |
|---|---|---|
| `SourceImage` | `text` | căutare pe cuvinte (`query_string` din regulile atomice) |
| `SourceImage.keyword` | `keyword` | valoarea exactă: filtre exacte, agregări |

### 1.2 Normalizer
Un **normalizer** transformă o valoare `keyword` **înainte** să fie salvată în index. Filtrul `lowercase` o trece în litere mici. Valoarea din document (`_source`) **nu** se schimbă: se schimbă doar ce se salvează pentru căutare și agregare.

### 1.3 Index template
Un **index template** e un mapping pe care OpenSearch îl aplică **automat** fiecărui index **nou** al cărui nume se potrivește cu `index_patterns`. Un index care există deja **nu** e afectat. De aceea templateul trebuie creat **înainte** de prima încărcare de evenimente.

În template, `dynamic_templates` spune cum se mapează un câmp nou. Regula noastră se aplică doar valorilor de tip text (`"match_mapping_type": "string"`):
- `@timestamp` e recunoscut ca dată **înaintea** acestei reguli și rămâne `date`;
- `EventID` e număr, deci rămâne `long`.

### 1.4 Rezultatul: trei moduri de a căuta același câmp

| Câmp | Tip | La ce folosește | Stare |
|---|---|---|---|
| `SourceImage` | `text` | regulile atomice (`query_string`) | neschimbat |
| `SourceImage.keyword` | `keyword` | valoarea exactă, afișare | neschimbat |
| `SourceImage.lower` | `keyword` + normalizer `lowercase` | grupare și numărare fără diferențe de litere | **nou** |

`ignore_above: 256` rămâne la fel pe ambele subcâmpuri keyword. O valoare mai lungă, de exemplu un `CommandLine` lung, nu e salvată ca keyword și rămâne căutabilă doar ca text.

---

## 2. Codul

### 2.1 `modules/opensearch/opensearch.py`: constantele

```python
EVENTS_NORMALIZER = "lowercase_normalizer"
EVENTS_LOWER_SUBFIELD = "lower"

EVENTS_TEMPLATE_BODY = {
    "settings": {"analysis": {"normalizer": {
        "lowercase_normalizer": {"type": "custom", "filter": ["lowercase"]}}}},
    "mappings": {"dynamic_templates": [
        {"strings_with_lowercase_keyword": {
            "match_mapping_type": "string",
            "mapping": {"type": "text", "fields": {
                "keyword": {"type": "keyword", "ignore_above": 256},
                "lower":   {"type": "keyword", "ignore_above": 256, "normalizer": "lowercase_normalizer"}}}}}]},
}
```

- `settings.analysis.normalizer` **definește** normalizerul și îi dă un nume.
- `mappings.dynamic_templates` îl **folosește** pe subcâmpul `lower`.
- `keyword` e copiat identic din mapping-ul implicit, ca regulile existente să vadă exact aceleași câmpuri ca înainte.

`events_template_name(events_index)` dă numele templateului: `"windows-events"` → `"hids-events-windows-events"`. Fiecare index de evenimente are templateul lui.

### 2.2 `init_events_template(events_index) -> bool`
Trimite `PUT _index_template/hids-events-<index>` cu:

```python
{"index_patterns": [events_index], "priority": 100, "template": EVENTS_TEMPLATE_BODY}
```

- `index_patterns` conține **numele exact** al indexului, deci templateul nu atinge niciun alt index (`hids-alerts`, indexurile de validare).
- `priority: 100`: dacă alt template s-ar potrivi cu același nume, câștigă cel cu prioritatea mai mare.
- Un `PUT` repetat înlocuiește templateul cu același conținut, deci apelul la fiecare pornire e sigur.
- Întoarce `True` la răspuns `200`/`201`, `False` (cu avertisment în log) altfel.

### 2.3 `events_index_has_lower_fields(events_index) -> Optional[bool]`
Citește `GET <index>/_mapping` și caută regula `strings_with_lowercase_keyword`:

| Rezultat | Înseamnă |
|---|---|
| `None` | indexul nu există încă; templateul se va aplica la creare |
| `True` | indexul a fost creat cu templateul |
| `False` | indexul exista dinainte; nu are `.lower` până la migrare (pasul 4) |

### 2.4 `modules/parser/main.py`: apelul
Imediat după `init_index()` (indexul de alerte) și **înainte** de `ingest_file`:

```python
if not os_connector.init_events_template(events_index):
    print(f"Warning: the index template for {events_index} could not be created")
elif os_connector.events_index_has_lower_fields(events_index) is False:
    print(f"Note: {events_index} was created before its index template and has no .lower fields yet")
```

Pe datele tale actuale, la pornire va apărea `Note: windows-events was created before its index template...`, pentru că indexul a fost creat înainte de template. Se rezolvă la pasul 4.

**Ce nu se schimbă la pasul 1:** nicio cerere și nicio regulă nu folosește încă `.lower`, deci alertele sunt identice cu cele de dinainte.

---

## 3. Testul (valori reale)

Index temporar `hids-test-template-step1`, 3 evenimente Sysmon 10, șters la final împreună cu templateul:

| `TargetImage` scris | Evenimente |
|---|---|
| `C:\windows\System32\svchost.exe` | 2 |
| `C:\windows\system32\svchost.exe` | 1 |

```
1. init_events_template: True
   template name: hids-events-hids-test-template-step1
   before the index exists, has_lower_fields = None
2. ingest_file: 3 events
3. mapping TargetImage: {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256},
                         "lower": {"type": "keyword", "ignore_above": 256, "normalizer": "lowercase_normalizer"}}}
   mapping @timestamp: {"type": "date"}
   mapping EventID: {"type": "long"}
4. terms on TargetImage.keyword  -> [('C:\\windows\\System32\\svchost.exe', 2), ('C:\\windows\\system32\\svchost.exe', 1)]
4. terms on TargetImage.lower    -> [('c:\\windows\\system32\\svchost.exe', 3)]
5. _source keeps the original spelling: C:\windows\System32\svchost.exe | hits 3
6. has_lower_fields: hids-test-template-step1 = True | windows-events = False
   index_patterns of the template: ['hids-test-template-step1']
7. cleanup: index exists = False | template exists = False
```

Ce arată:
- **(3)** câmpurile text primesc `.lower`, iar data și numărul rămân `date` și `long`;
- **(4)** pe `.keyword` sunt 2 grupuri (2 + 1); pe `.lower`, **un singur grup cu 3**: exact problema din APT29 (1132 + 98) rezolvată în OpenSearch;
- **(5)** documentul păstrează scrierea originală, utilă la afișare (pasul 3);
- **(6)** `windows-events` existent nu are `.lower`, deci are nevoie de migrare (pasul 4);
- **(7)** după test nu a rămas nimic: niciun index, niciun template.
