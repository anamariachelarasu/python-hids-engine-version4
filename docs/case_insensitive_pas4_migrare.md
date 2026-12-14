# Grupare fără diferențe de litere mari/mici: pasul 4, migrarea indexului `windows-events`

**Pasul 1** a creat index template-ul, care se aplică doar indexurilor **noi**. `windows-events` exista dinainte, deci nu avea subcâmpurile `.lower`. **Pasul 4** le adaugă **pe loc**, fără să șteargă sau să copieze evenimentele.

---

## 1. Teoria

### 1.1 De ce nu e suficient templateul
Mapping-ul unui index se stabilește când indexul e creat și când apar câmpuri noi. Un template schimbat după aceea nu atinge indexurile care există deja.

### 1.2 Cele trei operații ale migrării

| # | Operația | De ce | Efect asupra indexului |
|---|---|---|---|
| 1 | `_close` → `PUT _settings` (normalizer) → `_open` | Setările de analiză (`analysis`) se pot schimba doar cu indexul **închis** | Câteva secunde fără căutări și scrieri |
| 2 | `PUT _settings` (limita de câmpuri), apoi `PUT _mapping` | Adaugă subcâmpul `lower` la fiecare câmp text existent, plus regula dinamică pentru câmpurile viitoare. Unui câmp existent i se poate adăuga un subcâmp nou; nimic din ce există nu se modifică | Fără întrerupere |
| 3 | `_update_by_query` (fără script) | Un subcâmp nou se completează doar când documentul e indexat. Operația reindexează fiecare document cu propriul `_source`, neschimbat | Fără întrerupere; rulează ca task de fundal |

Documentele, `_id`-urile și `_source`-ul rămân aceleași. Migrarea poate fi rulată de mai multe ori fără efect negativ: pașii 1 și 2 verifică întâi dacă mai e ceva de făcut. Pasul 3 se repetă, dar fără schimbări.

**Alternativa din producție:** reindexarea într-un index nou, creat din template, urmată de mutarea unui *alias* pe el. Aici motorul citește indexul direct după nume, așa că migrarea pe loc păstrează totul neschimbat.

### 1.3 Limita de câmpuri (problemă descoperită la migrare)
OpenSearch refuză un mapping cu mai mult de `index.mapping.total_fields.limit` câmpuri (implicit **1000**), iar subcâmpurile se numără și ele. Cu `.lower`, un câmp text devine 3 câmpuri (text, keyword, lower):

```
369 câmpuri text × 3 + 10 numerice + 9 date = 1126  >  1000
```

Prima rulare pe `windows-events` a fost refuzată atomic de OpenSearch (`Limit of total fields [1000] has been exceeded`), fără nicio modificare a mapping-ului.

Soluția standard: limita din templateurile Beats (Winlogbeat), **10 000**, pentru că evenimentele Windows au multe nume diferite de câmpuri `EventData`. Limita e acum:
- în **template** (`EVENTS_TEMPLATE_BODY.settings.mapping.total_fields.limit`), pentru indexurile noi;
- în **migrare** (pasul 2), pentru indexurile existente. E o setare dinamică, deci nu cere închiderea indexului.

Fără limită în template, un index nou cu peste ~330 de câmpuri text ar fi refuzat evenimentele la încărcare. `ingest_file` nu verifică erorile din `_bulk`, deci evenimentele s-ar fi pierdut fără niciun mesaj.

---

## 2. Codul

### 2.1 `modules/opensearch/opensearch.py`

| Funcția | Ce face |
|---|---|
| `EVENTS_TOTAL_FIELDS_LIMIT = 10000` | limita de câmpuri, adăugată și în `EVENTS_TEMPLATE_BODY` |
| `text_fields_without_lower(properties)` | câmpurile text fără `lower` (parcurge și obiectele imbricate), de exemplu `['@version', 'AccessList', ...]` |
| `properties_with_lower(properties)` | copia mapping-ului, cu `lower` adăugat lângă `keyword` |
| `add_events_normalizer(index)` | operația 1; dacă normalizerul există deja, nu închide indexul. Redeschide indexul și când setarea e refuzată (`finally`) |
| `add_events_lower_fields(index)` | operația 2: limita, apoi `PUT _mapping` cu `dynamic_templates` și proprietățile cu `lower` |
| `refill_events_index(index)` | operația 3: `_update_by_query?conflicts=proceed&refresh=true&wait_for_completion=false&slices=auto`, apoi urmărește task-ul prin `GET _tasks/<id>` |
| `migrate_events_index(index)` | cele trei operații, plus un raport |

### 2.2 `modules/opensearch/migrate_events_index.py` (nou)

```powershell
python -m modules.opensearch.migrate_events_index windows-events
```

Comanda citește `config.json`, verifică conexiunea și actualizează templateul indexului. Apoi rulează migrarea și afișează raportul. Codul de ieșire e 1 dacă există documente care nu au putut fi actualizate. **Motorul nu trebuie să ruleze în timpul migrării.**

### 2.3 `modules/parser/main.py`
Mesajul de la pornire pentru un index fără `.lower` indică acum comanda de migrare.

---

## 3. Testele și migrarea (valori reale)

### 3.1 Copie parțială, migrată de două ori
4983 de evenimente (02:47–02:57), copiate într-un index fără template:

```
text fields without .lower: 152
before, terms on TargetImage.keyword (svchost): [('C:\windows\System32\svchost.exe', 1132), ('C:\windows\system32\svchost.exe', 101)]
migration 1: normalizer_added True,  text_fields_given_lower 152, documents_updated 4983, failures 0
migration 2: normalizer_added False, text_fields_given_lower 0,   documents_updated 4983, failures 0
same _id set: True | identical _source for all: True
after, terms on TargetImage.lower (svchost): [('c:\windows\system32\svchost.exe', 1233)]
```

### 3.2 Copie completă (toate cele 369 de câmpuri text)

```
full copy: 196081 events in 33.1 s
migration: text_fields_given_lower 369, documents_updated 196081, failures 0  (57 s)
text fields: 369 | with .lower: 369
new index from template: 196081 events, created 196081 | failures 0 | limit 10000
```

Al doilea rând arată că un index **nou**, creat din template, primește toate evenimentele, deci limita de câmpuri e corectă.

### 3.3 `windows-events`

```
{'index': 'windows-events', 'normalizer_added': False, 'text_fields_given_lower': 369,
 'documents_total': 196081, 'documents_updated': 196081, 'failures': 0, 'took_ms': 33424}
```

`normalizer_added: False`: normalizerul fusese adăugat la prima încercare, cea oprită de limită. Verificarea de după:

```
status: yellow open 196081
total_fields.limit: 10000 | normalizer: ['lowercase_normalizer']
text fields: 369 | with .lower: 369
Hostname        .keyword in 196081 | .lower in 196081
TargetImage     .keyword in 39378  | .lower in 39378
TargetUserName  .keyword in 3201   | .lower in 3201
top groups on TargetImage.keyword  [([svchost, System32\svchost], 1132), ([svchost, system32\svchost], 98), ...]
top groups on TargetImage.lower    [([svchost, system32\svchost], 1230), ...]
```

Fiecare document care are `.keyword` are acum și `.lower`. Grupul svchost → svchost, numărat pe `.lower`, are **1230** de evenimente (1132 + 98) în fereastra regulii `Repeated Process Access` (02:52:26 → 02:57:26).

`yellow` e starea obișnuită pe un singur nod: replica nu are pe ce nod să fie plasată. Era la fel și înainte.

---

## 4. Starea de acum
- `windows-events` are `.lower`, dar **regulile din `rules.db` grupează încă pe `.keyword`**. Alertele sunt la fel ca înainte până la **pasul 5** (reimportul regulilor).
- Templateul `hids-events-windows-events` include limita de câmpuri. Dacă indexul e șters și recreat, primește `.lower` de la început.
