# Etapa 5: regulile `temporal` în scheduler (`run_window`)

Documentul explică ce s-a adăugat în [`modules/parser/main.py`](../modules/parser/main.py) în etapa 5. Celelalte documente:
- planurile: [corelatii_explicat.md](corelatii_explicat.md) (etapele 1–2);
- evaluarea unei reguli `temporal`: [etapa3_temporal_explicat.md](etapa3_temporal_explicat.md) (etapa 3);
- chaining: [etapa4_chaining_explicat.md](etapa4_chaining_explicat.md) (etapa 4);
- setul de validare: [validare_temporal.md](validare_temporal.md).

**Ce face etapa 5.** Până acum, `temporal.py` știa să evalueze o regulă `temporal`, dar nimeni nu îl apela: `run_window` rula doar regulile atomice și `event_count`. Acum `run_window`:
1. împarte regulile de corelație după tip: `event_count`, `temporal` și sărite;
2. lansează regulile `temporal` **în paralel** cu celelalte, în același grup de fire de execuție (thread pool);
3. înregistrează eșecurile lor în `failures`, la fel ca pentru celelalte reguli;
4. aplică **același cooldown** ca la `event_count`: un atac dă o singură alertă, nu una la fiecare minut;
5. afișează motivul unei reguli sărite **o singură dată**, nu la fiecare fereastră.

Toate valorile din secțiunile 2 și 3 sunt **reale**. Au fost copiate din rularea codului pe setul de validare (`data/validation/temporal`), cu motorul de căutare offline `MemorySearch`. Același rezultat se obține și cu OpenSearch real (secțiunea 4).

Cuprins:

1. [Teoria](#1-teoria)
2. [Exemplul](#2-exemplul)
3. [Codul nou, pas cu pas](#3-codul-nou-pas-cu-pas)
4. [Cum a fost testat](#4-cum-a-fost-testat)
5. [Limite și ce urmează](#5-limite-și-ce-urmează)

---

## 1. Teoria

### 1.1 Ce face scheduler-ul la fiecare fereastră

Scheduler-ul din `main()` împarte timpul în ferestre consecutive de `--interval` secunde (implicit 60). Pentru fiecare fereastră completă `[E - 60 s, E)` apelează:

```python
stats, ok = run_window(os_connector, events_index, executor, atomic_rules, correlation_rules, window, out, cooldowns, failures)
```

`run_window` lucrează în patru pași:

```
1. regulile atomice        toate lansate în paralel; se așteaptă toate răspunsurile
2. regulile de corelație   event_count + temporal, toate lansate în paralel; se așteaptă toate
                           (aici se aplică cooldown-ul)
3. livrarea                alertele ferestrei sunt trimise la OpenSearch (_bulk)
4. scrierea                doar dacă livrarea a reușit: alertele intră în fișierul local,
                           iar cooldown-urile noi sunt păstrate
```

**Totul sau nimic.** Dacă livrarea eșuează, `run_window` întoarce `ok = False`. Atunci checkpoint-ul nu avansează, iar fereastra va fi procesată din nou mai târziu. Cooldown-urile pornite în fereastra eșuată sunt **aruncate**: altfel, la reluare, fereastra și-ar suprima singură propriile alerte.

Etapa 5 schimbă doar pasul 2.

### 1.2 Trei feluri de reguli de corelație

Fiecare regulă de corelație are un `correlation_plan`, făcut la import (etapa 2). `split_correlation_rules` o pune într-una din trei liste:

| Planul | Lista | Ce se întâmplă |
|---|---|---|
| `{}` (regulă importată înainte de etapa 1) | `event_count` | singurul tip care exista atunci |
| `"type": "event_count"` | `event_count` | se execută `query_body` salvat, o singură cerere de agregare, ca înainte |
| `"type": "temporal"` | `temporal` | `temporal.evaluate_temporal(...)`: mai multe cereri, cu chaining |
| are `"skip_reason"` | sărite | nu se poate executa: tip nesuportat (`value_count`), regulă referențiată lipsă, ciclu ... |
| alt `"type"`, fără `skip_reason` | sărite | un tip pe care motorul nu îl cunoaște, deci tot nu se poate rula |

### 1.3 Paralelism: `submit` și `as_completed`

`executor` este un `ThreadPoolExecutor`, un grup de `--workers` fire de execuție (implicit 4) care așteaptă sarcini.
- `executor.submit(funcție, argumente...)` pune o sarcină în coadă și întoarce **imediat** un `Future`, o „chitanță” pentru un rezultat care va veni.
- `as_completed(lista de Future)` dă chitanțele **în ordinea în care se termină**, nu în ordinea în care au fost trimise.
- `future.result()` dă rezultatul funcției.

Toate sarcinile de corelație sunt trimise **înainte** să se aștepte vreun rezultat. Așa, cât timp o regulă `temporal` așteaptă răspunsul OpenSearch, celelalte fire lucrează la cererile altor reguli.

O regulă `temporal` înseamnă **mai multe cereri una după alta** (câte una pentru fiecare regulă referențiată, plus paginile; vezi etapa 3). Toate aceste cereri rulează în **același** fir. Ce rulează în paralel sunt regulile, nu cererile unei reguli.

### 1.4 Eșecuri: o regulă care eșuează nu le oprește pe celelalte

`execute_temporal` face pentru o regulă `temporal` ce face `execute_search` pentru celelalte reguli:
- **încearcă de două ori**, cu o pauză de 0,5 s între încercări (un OpenSearch ocupat răspunde des a doua oară);
- **nu ridică excepția, o întoarce**: `(regula, None, eroarea)`. O excepție ridicată într-un fir ar apărea la `future.result()` și ar opri tot `run_window`. Întoarsă ca valoare, ea devine o simplă intrare în `failures`.

`failures` ajunge, în `main()`, în fișierul `data/failed_rules/failed_windows_path.jsonl`. Așa se vede mai târziu ce reguli n-au fost evaluate în ce ferestre (o „gaură” în detecție).

Fereastra e considerată procesată (`ok = True`) dacă **măcar o regulă** a primit răspuns. Dacă toate eșuează (`queried == 0`), cel mai probabil OpenSearch nu e accesibil, deci fereastra se reia mai târziu.

### 1.5 Cooldown: un atac, o alertă

**Problema.** O regulă cu fereastra `L` se declanșează pentru un grup **cât timp** evenimentele care au declanșat-o sunt în `[E - L, E)`. Pentru că ferestrele a două tick-uri consecutive se suprapun (`L` = 10 minute, pas = 1 minut), același atac declanșează regula la **multe tick-uri la rând**. În setul de validare, `fail_then_privileged` se declanșează pentru `erin/DC02` la 10 tick-uri: 13:04, 13:05, ..., 13:13.

**Regula.** Pentru fiecare alertă se calculează o cheie `(regula, grupul)`:
- prima dată, alerta e livrată și cheia primește un termen de expirare `E + L`;
- la tick-urile `E' < E + L`, alertele cu aceeași cheie sunt **suprimate** (`stats["suppressed"]`);
- de la `E + L`, cheia a expirat și e ștearsă.

**De ce `E + L`.** Evenimentele care au declanșat alerta la `E` sunt toate în `[E - L, E)`. La tick-ul `E + L`, fereastra e `[E, E + L)`, deci **niciunul** dintre ele nu mai e înăuntru. O nouă declanșare, de la `E + L` încolo, vine sigur din evenimente noi, adică dintr-un atac nou.

`L` e calculat la fel ca fereastra regulii: `max(timespan, intervalul scheduler-ului)`. Pentru `event_count` e funcția `loopback_seconds`, pentru `temporal` e `lookback_seconds_of` din `temporal.py`.

**Cheia `temporal` e normalizată.** `temporal.py` unește grupurile regulilor referențiate fără să țină cont de litere mari și mici (`Admin` = `admin`). Alerta arată valorile **primei reguli care are grupul**. Dar „prima regulă care are grupul” se poate schimba de la o fereastră la alta. Exemplul S15 din secțiunea 2.3: același calculator apare ca `SRV04`, apoi ca `srv04`. Dacă cheia ar folosi valorile afișate, `srv04` ar părea alt grup și ar da a doua alertă pentru același atac. De aceea `temporal_cooldown_key` folosește valorile normalizate (`normalize`: litere mici, fără spații la capete), aceleași pe care le folosește și `temporal.py` ca să unească grupurile.

### 1.6 Motivul de sărire, afișat o singură dată

Scheduler-ul reîncarcă regulile din baza de date la fiecare tick (ca o regulă activată sau dezactivată să conteze fără repornire). Un mesaj de tipul „regula X e sărită pentru că ...”, afișat la fiecare fereastră, ar însemna 1440 de linii identice pe zi.

`REPORTED_SKIPS` ține minte perechile `(regulă, motiv)` deja afișate, cât timp rulează programul. Dacă motivul se schimbă (de exemplu regula a fost reimportată și lipsește acum altă regulă referențiată), perechea e nouă și mesajul apare din nou.

---

## 2. Exemplul

Setul de validare (`data/validation/temporal`) are 90 de evenimente pe 2 martie 2026 și 11 reguli:
- 5 reguli atomice: `failed_logon` (4625), `privileged_logon` (4672), `user_created` (4720), `group_member_added` (4732), `log_cleared` (1102);
- 6 reguli de corelație: o regulă `event_count` (`many_failed`), patru reguli `temporal` și o regulă `value_count` (`accounts_per_host`), adăugată în etapa 5 ca să fie sărită.

Toate cele 11 sunt active. Importul le adaugă dezactivate (`enabled = 0`), iar validarea le activează în baza temporară.

### 2.1 Împărțirea

Regulile de corelație, în ordinea din baza de date, și listele rezultate:

```
correlation_rules = [Account tampering on host, Many accounts failing on one host,
                     Brute force followed by privileged logon, Failed logon followed by privileged logon,
                     Brute force, privileged logon and log cleared on host, Many failed logons]

event_count: [Many failed logons]
temporal:    [Account tampering on host, Brute force followed by privileged logon,
              Failed logon followed by privileged logon, Brute force, privileged logon and log cleared on host]
sărite:      [Many accounts failing on one host]   motiv: "unsupported correlation type: value_count"
```

La prima fereastră se afișează, o singură dată pentru toată ziua:

```
skipped: Many accounts failing on one host | unsupported correlation type: value_count
```

### 2.2 Fereastra `[13:03, 13:04)`: atacul lui `erin`

Evenimentele de pe `DC02`:

```
13:01:00  4625  erin   (logon eșuat)
13:01:30  4625  erin
13:02:00  4625  erin
13:02:30  4625  erin
13:03:00  4625  erin
13:03:30  4672  erin   (logon cu privilegii speciale)
```

La `E = 13:04` se declanșează trei reguli de corelație pentru `erin/DC02`:

| Regula | Fereastra `[E - L, E)` | De ce |
|---|---|---|
| `many_failed` (event_count, 5 min) | `[12:59, 13:04)` | 5 logon-uri eșuate, `gte 5` |
| `fail_then_privileged` (temporal, 10 min) | `[12:54, 13:04)` | `failed_logon` și `privileged_logon` au grupul: 2 reguli din 2 |
| `bf_then_privileged` (temporal, 10 min) | `[12:54, 13:04)` | `many_failed` s-a declanșat la 13:04 ∈ `(12:54, 13:04]`, iar `privileged_logon` are grupul |

Ce întoarce `run_window` (`stats` e un `Dict[str, int]`):

```python
stats = {'queried': 10, 'failed': 0, 'atomic': 2, 'corr': 3, 'suppressed': 0, 'rejected': 0, 'undelivered': 0}
ok = True
```

`queried = 10` înseamnă 5 reguli atomice + 1 `event_count` + 4 `temporal`. Regula sărită nu e interogată.

Liniile scrise în fișierul de alerte (`out`), câte un `Alert.to_json()` pe linie:

```
atomic       Failed logon                                 {'TargetUserName': 'erin', 'Hostname': 'DC02'}  event_count 1
atomic       Special privileges assigned to new logon     {'Hostname': 'DC02'}                              event_count 1
correlation  Many failed logons                           {'TargetUserName': 'erin', 'Hostname': 'DC02'}  event_count 5
correlation  Brute force followed by privileged logon     {'user': 'erin', 'Hostname': 'DC02'}            event_count 6, rules_matched 2
correlation  Failed logon followed by privileged logon    {'user': 'erin', 'Hostname': 'DC02'}            event_count 6, rules_matched 2
```

Dicționarul `cooldowns` după fereastră (`Dict[Tuple, datetime]`):

```python
{
  ('Many failed logons', (('Hostname', 'DC02'), ('TargetUserName', 'erin'))):                   <13:09>,   # 13:04 + 300 s
  ('Brute force followed by privileged logon', (('Hostname', 'dc02'), ('user', 'erin'))):        <13:14>,   # 13:04 + 600 s
  ('Failed logon followed by privileged logon', (('Hostname', 'dc02'), ('user', 'erin'))):       <13:14>,
}
```

Diferența dintre chei se vede direct: cheia `event_count` păstrează valorile așa cum sunt (`DC02`), iar cheile `temporal` sunt normalizate (`dc02`). Cheile nu se amestecă niciodată, pentru că primul element e regula.

**Fereastra următoare, `E = 13:05`.** Toate trei regulile se declanșează din nou pentru `erin/DC02`, cu aceleași evenimente. Toate trei sunt suprimate:

```python
stats = {'queried': 10, 'failed': 0, 'atomic': 0, 'corr': 0, 'suppressed': 3, 'rejected': 0, 'undelivered': 0}
```

### 2.3 Scenariul S15: aceeași gazdă scrisă în trei feluri

S15 a fost adăugat în etapa 5 pentru cheia normalizată. Trei evenimente pe același calculator, scris diferit:

```
22:01  4720  Hostname "SRV04"   user_created
22:05  4732  Hostname "srv04"   group_member_added
22:12  1102  Hostname "Srv04"   log_cleared
```

`account_tampering` cere cel puțin 2 din cele 3 reguli în 15 minute, pentru același `Hostname`. Fereastră cu fereastră (valori reale):

| `E` | `temporal.py` întoarce | `run_window` | cheia de cooldown |
|---|---|---|---|
| 22:05 | nimic (doar 4720 în fereastră) | – | – |
| **22:06** | `{'Hostname': 'SRV04'}`, 2 reguli | **livrată** (`corr 1`) | `(... , (('Hostname', 'srv04'),))` → expiră 22:21 |
| 22:07 – 22:12 | `{'Hostname': 'SRV04'}`, 2 reguli | suprimată | aceeași |
| 22:13 – 22:16 | `{'Hostname': 'SRV04'}`, **3** reguli (a intrat și 1102) | suprimată | aceeași |
| 22:17 – 22:20 | `{'Hostname': 'srv04'}` (**altă scriere**), 2 reguli | suprimată | aceeași |
| 22:21 | nimic (în `[22:06, 22:21)` e doar 1102) | – | ștearsă (`22:21 <= 22:21`) |

**Ce se întâmplă la 22:17.** 4720 (22:01) iese din fereastra `[22:02, 22:17)`. Prima regulă care mai are grupul e acum `group_member_added`, care scrie `srv04`, deci alerta arată `srv04`. Cheia rămâne aceeași, pentru că ambele forme dau aceeași cheie:

```python
temporal_cooldown_key(account_tampering, {'Hostname': 'SRV04'}) = ('Account tampering on host', (('Hostname', 'srv04'),))
temporal_cooldown_key(account_tampering, {'Hostname': 'srv04'}) = ('Account tampering on host', (('Hostname', 'srv04'),))
```

Fără normalizare (mutația M12 din secțiunea 4.2), la 22:17 ar apărea o a doua alertă pentru același atac.

### 2.4 Toată ziua

Verificarea 3 a validării apelează `run_window` pentru fiecare fereastră de 60 s de la 07:50 la 22:40 (891 de ferestre), cu același dicționar `cooldowns`, exact ca `main()`. Rezultatul:

| Regula | Declanșări (tick × grup) | Alerte livrate |
|---|---|---|
| `many_failed` | 23 | 7 |
| `fail_then_privileged` | 86 | 10 |
| `account_tampering` | 42 | 3 |
| `bf_then_privileged` | 46 | 6 |
| `host_compromise` | 54 | 2 |
| **total** | **251** | **28** |

251 − 28 = **223 suprimate**: fără cooldown, aceleași 28 de atacuri ar fi dat 251 de alerte. Cele 28 de alerte sunt exact lista scrisă de mână în `expected.json` (secțiunea `scheduler`). Pe lângă ele s-au livrat 67 de alerte atomice: 95 de documente în total, fiecare cu `_id`-ul ei.

---

## 3. Codul nou, pas cu pas

### 3.0 Privire de ansamblu

```
run_window(..., window, out, cooldowns, failures)
 ├─ regulile atomice                                             (neschimbat)
 ├─ ștergerea cooldown-urilor expirate                            (neschimbat)
 ├─ split_correlation_rules(correlation_rules)                    nou
 ├─ report_skipped_rules(skipped_rules)                           nou
 ├─ submit: execute_search  pentru fiecare regulă event_count     (neschimbat)
 ├─ submit: execute_temporal pentru fiecare regulă temporal       nou
 ├─ rezultatele event_count + cooldown                            (neschimbat)
 ├─ rezultatele temporal:  eșec -> failures                       nou
 │                         altfel, pentru fiecare alertă:
 │                           temporal_cooldown_key + cooldown     nou
 ├─ queried == 0 și failed > 0  ->  ok = False                    (neschimbat)
 ├─ deliver_alerts                                                (neschimbat)
 └─ scrierea în out + cooldowns.update(new_cooldowns)             (neschimbat)
```

Importuri noi în `main.py`:

```python
from typing import Any, Dict, Optional, Set, Tuple, List                  # Set: pentru REPORTED_SKIPS
from modules.parser.correlation_plan import normalize                     # aceeași normalizare ca temporal.py
from modules.parser.temporal import evaluate_temporal, lookback_seconds_of
```

### 3.1 `REPORTED_SKIPS`

```python
REPORTED_SKIPS: Set[Tuple[str, str]] = set()
```

O **mulțime** (`set`) de perechi `(identitatea regulii, motiv)`. Spre deosebire de o listă, o mulțime nu păstrează dubluri, iar testul `x in mulțime` e rapid. E o variabilă a **modulului**: e creată o singură dată, la `import`, și trăiește cât programul.

Valoarea reală după prima fereastră a zilei:

```python
{('Many accounts failing on one host', 'unsupported correlation type: value_count')}
```

Identitatea e `rule.rule_id`, iar dacă acesta lipsește, `rule.title`. Pentru regulile de corelație din setul de validare (care nu au câmpul `id:` în YAML), importul pune titlul și în `rule_id`.

### 3.2 `split_correlation_rules(correlation_rules)`

```
intrare:  List[RuleRecord]
ieșire:   Tuple[List[RuleRecord], List[RuleRecord], List[RuleRecord]]  =  (event_count, temporal, sărite)
```

```python
for rule in correlation_rules:
    plan = rule.correlation_plan or {}             # None (coloană goală) devine {}
    plan_type = plan.get("type", "event_count")    # fără "type": regulă veche, deci event_count
    if plan.get("skip_reason"):
        skipped_rules.append(rule)
    elif plan_type == "event_count":
        event_count_rules.append(rule)
    elif plan_type == "temporal":
        temporal_rules.append(rule)
    else:
        skipped_rules.append(rule)
```

`skip_reason` e verificat **primul**: o regulă `temporal` cu o regulă referențiată lipsă are `"type": "temporal"` **și** `skip_reason`, iar ea trebuie sărită, nu rulată.

`plan.get("type", "event_count")` întoarce valoarea de la cheia `"type"` sau, dacă cheia nu există, al doilea argument. E un mod scurt de a scrie „dacă lipsește, presupune `event_count`”.

Pe setul de validare, rezultatul e cel din secțiunea 2.1.

### 3.3 `skip_reason_of(rule)` și `report_skipped_rules(skipped_rules)`

```python
def skip_reason_of(rule) -> str:
    plan = rule.correlation_plan or {}
    if plan.get("skip_reason"):
        return str(plan["skip_reason"])
    return "correlation type " + str(plan.get("type")) + " is not supported"
```

| Planul | Motivul |
|---|---|
| `{"type": "value_count", "skip_reason": "unsupported correlation type: value_count"}` | `unsupported correlation type: value_count` (scris la import) |
| `{"type": "temporal_ordered"}` | `correlation type temporal_ordered is not supported` |

```python
def report_skipped_rules(skipped_rules) -> None:
    for rule in skipped_rules:
        identity = rule.rule_id if rule.rule_id else rule.title
        reason = skip_reason_of(rule)
        if (identity, reason) in REPORTED_SKIPS:
            continue                                   # deja afișat: nimic
        REPORTED_SKIPS.add((identity, reason))
        print(f"skipped: {rule.title} | {reason}")
```

`REPORTED_SKIPS.add(...)` modifică mulțimea **de la nivelul modulului**. Funcția nu are nevoie de `global`, pentru că nu înlocuiește variabila (nu scrie `REPORTED_SKIPS = ...`), ci doar schimbă obiectul la care aceasta se referă.

### 3.4 `execute_temporal(os_connector, events_index, rule, window)`

```
intrare:  conectorul, indexul de evenimente, RuleRecord, window = ("@timestamp", început, sfârșit)
ieșire:   Tuple[RuleRecord, Optional[List[Alert]], Optional[Exception]]
          (regula, alertele, None)   dacă a reușit
          (regula, None, eroarea)    dacă a eșuat de două ori
```

```python
for attempt in range(2):                     # attempt = 0, apoi 1
    try:
        alerts = evaluate_temporal(os_connector, events_index, rule, window)
        return rule, alerts, None
    except Exception as e:
        if attempt == 1:                     # a doua încercare a eșuat și ea
            return rule, None, e
        time.sleep(0.5)
```

Funcția rulează într-un fir din `executor`. Regula e întoarsă împreună cu rezultatul pentru că `as_completed` dă rezultatele în altă ordine decât au fost trimise. Fără regulă în rezultat, n-am ști cărei reguli îi aparține.

Valori reale, pentru `bf_then_privileged` la 13:04: `(RuleRecord(title='Brute force followed by privileged logon', ...), [Alert(group_key={'user': 'erin', 'Hostname': 'DC02'}, event_count=6, ...)], None)`.

### 3.5 `temporal_cooldown_key(rule, alert)`

```
intrare:  RuleRecord, Alert
ieșire:   Tuple[str, Tuple[Tuple[str, str], ...]]  =  (regula, ((câmp, valoare normalizată), ...))
```

```python
rule_identifier = rule.rule_id if rule.rule_id else rule.title
group_items = []
if alert.group_key:
    for name in alert.group_key:
        group_items.append((name, normalize(alert.group_key[name])))
group_items.sort()
return (rule_identifier, tuple(group_items))
```

| `alert.group_key` | cheia |
|---|---|
| `{'user': 'Carol', 'Hostname': 'WS03'}` | `('Failed logon followed by privileged logon', (('Hostname', 'ws03'), ('user', 'carol')))` |
| `{'Hostname': ' ws03', 'user': 'carol'}` | aceeași |
| `{'Hostname': 'SRV04'}` sau `{'Hostname': 'srv04'}` | `('Account tampering on host', (('Hostname', 'srv04'),))` |

De ce așa:
- **`sort()`**: perechile sunt sortate după numele câmpului, deci ordinea câmpurilor din `group_key` nu contează.
- **`tuple(...)`**: o cheie de dicționar trebuie să nu se poată schimba. O listă se poate schimba, deci nu poate fi cheie. Un tuplu nu se poate schimba, deci poate.
- **Fără group-by**, `group_key` e `{}`, iar cheia e `(regula, ())`: o singură cheie pentru toată regula.

### 3.6 Blocul nou din `run_window`

**Lansarea.** Imediat după regulile `event_count`, fără să se aștepte nimic:

```python
event_count_rules, temporal_rules, skipped_rules = split_correlation_rules(correlation_rules)
report_skipped_rules(skipped_rules)

corr_futures = [executor.submit(execute_search, ...) for r in event_count_rules]      # ca înainte

temporal_futures = []
for rule in temporal_rules:
    temporal_futures.append(executor.submit(execute_temporal, os_connector, events_index, rule, window))
```

Atenție la fereastră: o regulă `event_count` primește fereastra deja lărgită (`correlation_windows`, de exemplu `[12:59, 13:04)` pentru `many_failed`). O regulă `temporal` primește fereastra scheduler-ului (`[13:03, 13:04)`), pentru că `temporal.py` o lărgește singur, separat pentru fiecare regulă referențiată (etapa 3).

**Rezultatele.** După blocul `event_count`:

```python
for future in as_completed(temporal_futures):
    rule, alerts, err = future.result()
    if err is not None or alerts is None:
        stats["failed"] += 1
        print(f"failed: {rule.title} | {str(err)[:150]}")
        if failures is not None:
            failures.append({"rule_title": ..., "rule_id": ..., "rule_type": ..., "error": str(err)[:300]})
        continue
    stats["queried"] += 1

    lookback = lookback_seconds_of(rule.correlation_plan, window)        # 600 pentru bf_then_privileged

    for alert in alerts:
        key = temporal_cooldown_key(rule, alert)
        expires = new_cooldowns.get(key) or cooldown.get(key)
        if expires is not None and w_end < expires:
            stats["suppressed"] += 1
            continue
        new_cooldowns[key] = w_end + timedelta(seconds=lookback)
        stats["corr"] += 1
        window_alerts.append(alert)
```

- `lookback_seconds_of` dă `L` pentru fereastra de 60 s: 600 pentru cele două reguli de 10 minute, 900 pentru `account_tampering`, 1800 pentru `host_compromise`.
- `new_cooldowns.get(key) or cooldown.get(key)`: întâi cooldown-urile pornite **în această fereastră**, apoi cele vechi. `a or b` dă `a` dacă `a` nu e `None` (sau gol), altfel `b`.
- Cooldown-urile noi stau în `new_cooldowns` și intră în `cooldown` abia **după** livrare (`cooldown.update(new_cooldowns)`, la sfârșitul `run_window`). E aceeași regulă ca la `event_count` (secțiunea 1.1).
- Cooldown-urile expirate (`expires <= w_end`) sunt șterse la începutul părții de corelații, de același cod ca înainte. Asta se vede în tabelul S15, la 22:21.

---

## 4. Cum a fost testat

### 4.1 Setul de validare: verificarea 3

[`validate_temporal.py`](../modules/parser/validate_temporal.py) are acum trei verificări (detalii în [validare_temporal.md](validare_temporal.md)):

```powershell
python modules/parser/validate_temporal.py                 # offline, 9 s
python modules/parser/validate_temporal.py --opensearch    # OpenSearch real
```

Verificarea 3 (nouă) apelează `main.run_window` pentru cele 891 de ferestre ale zilei și compară fluxul de alerte cu **două** răspunsuri:
- lista scrisă de mână în `expected.json` (28 de alerte, secțiunea 2.4);
- evaluatorul de referință (verificarea 2) plus cooldown-ul aplicat literal (`simulate_scheduler`).

Verifică în plus:
- motivul regulii sărite apare **exact o dată**;
- niciun eșec;
- fiecare fereastră se termină cu `ok = True`;
- fiecare linie din fișierul de alerte a ajuns în indexul de alerte.

Offline, conectorul e `OfflineConnector`: `search` merge la `MemorySearch`, iar `flush` pune alertele într-un dicționar `{_id: alertă}`. Cu `--opensearch`, alertele merg în indexul `hids-validation-alerts`, creat și șters de script (niciodată `hids-alerts`).

Rezultat offline:

```
windows 891, atomic alerts 67, correlation alerts 28, suppressed by the cooldown 223, failed 0, in the alerts index 95
PASS   the stream equals expected.json (28 alerts) and the reference + cooldown (28 alerts)

result: 39/39 hand-written checks passed, sweep: 10012 evaluations, 0 differences, scheduler: 28 alerts, 0 problems
OK
```

Rezultat cu OpenSearch real (OpenSearch 2.18, containerul `hids-opensearch`). Numerele sunt aceleași ca offline:

```
windows 891, atomic alerts 67, correlation alerts 28, suppressed by the cooldown 223, failed 0, in the alerts index 95
PASS   the stream equals expected.json (28 alerts) and the reference + cooldown (28 alerts)
indices hids-validation-temporal and hids-validation-alerts deleted (--keep-index to keep them)

result: 39/39 hand-written checks passed, sweep: 10012 evaluations, 0 differences, scheduler: 28 alerts, 0 problems
OK
```

Ce e diferit față de offline:
- `in the alerts index 95` nu mai e mărimea unui dicționar, ci răspunsul lui `_count` pe `hids-validation-alerts`, după `refresh`. Cele 67 de alerte atomice și 28 de corelație au ajuns prin `_bulk`, fiecare cu `_id`-ul ei, deci 95 de documente, exact câte linii a scris `run_window`.
- `many_failed` (`event_count`, grupat după 2 câmpuri) folosește agregarea `multi_terms` reală. Dă aceleași 7 alerte ca offline.
- Regulile temporale au trimis cererile `composite` + `date_histogram` reale, din 4 fire de execuție în paralel.

Durata: rularea completă a durat ~81 de minute, aproape tot timpul fiind sweep-ul (10012 evaluări, câteva cereri HTTP fiecare). Fără sweep (`--opensearch --no-sweep`), cu aceleași rezultate pentru verificările 1 și 3: ~6 minute (344 s), adică cam 0,4 s pentru o fereastră din cele 891 a lui `run_window` pe OpenSearch real.

### 4.2 Mutații în `main.py`

[`validate_temporal_mutations.py`](../modules/parser/validate_temporal_mutations.py) strică intenționat câte o copie din memorie a fișierului și verifică faptul că validarea observă greșeala. Pentru `main.py` sunt cinci greșeli noi:

| Mutația | Ce strică | Probleme găsite de verificarea 3 |
|---|---|---|
| M10 | regulile `temporal` puse la „sărite” | 43 |
| M11 | `REPORTED_SKIPS.add` lipsă: motivul la fiecare fereastră | 2 |
| M12 | cheia de cooldown cu valorile afișate, nenormalizate | 2 (alerta în plus de la 22:17, S15) |
| M13 | `lookback = 0`: fără cooldown pentru `temporal` | 414 |
| M14 | aceeași cheie pentru toate regulile (`""` în loc de regulă) | 10 |

Toate 14 mutațiile (M1–M9 în `temporal.py`, M10–M14 în `main.py`) sunt prinse. Verificările 1 și 2 nu pot prinde M10–M14, pentru că nu rulează `main.py`. M12 e prinsă doar datorită scenariului S15.

### 4.3 Teste punctuale: `test_stage5.py`, 20/20

Ce nu acoperă setul de validare (eșecuri, livrare eșuată, reîncercare) a fost testat separat, cu conectori care simulează defectele (scratchpad, `stage5\test_stage5.py`):

| Ce | Rezultat real |
|---|---|
| împărțirea | plan `{}`, `None`, `event_count` → event_count; `temporal` → temporal; `skip_reason` și `temporal_ordered` → sărite |
| motivul afișat o dată | 3 apeluri → 2 linii (2 reguli); motiv nou pentru aceeași regulă → afișat din nou |
| fereastra 13:04 | `queried 10, atomic 2, corr 3`; cooldown-urile din secțiunea 2.2 |
| fereastra 13:05 | `corr 0, suppressed 3` |
| cheia normalizată | `Carol/WS03` și `carol/ ws03` → aceeași cheie |
| cererile cu 4672 eșuează | eșuează exact cele 4 reguli care au nevoie de 4672 (atomica + 3 temporal, inclusiv `host_compromise` prin chaining); fiecare încercată de 2 ori (8 cereri eșuate); `many_failed` dă totuși alerta; `ok = True` |
| livrarea eșuează o dată | `ok = False`, `undelivered 5`, 0 linii scrise, 0 cooldown-uri păstrate; la reluare: `corr 3`, `suppressed 0`, aceleași 5 `_id`-uri |
| toate cererile eșuează | `queried 0, failed 10`, `ok = False` |
| plan imposibil de evaluat (fără `refs`) | înregistrat în `failures` (`error: "'refs'"`); celelalte reguli dau cele 3 alerte |
| `--workers` 1 și 8, toată ziua | aceleași 95 de documente |

`test_loopback.py` dă același rezultat ca înainte.

---

## 5. Limite și ce urmează

- **Un atac nou în timpul cooldown-ului e înghițit.** Dacă același grup e atacat din nou înainte de `E + L`, a doua declanșare e suprimată ca și cum ar fi același atac. E comportamentul existent de la `event_count`, păstrat intenționat la fel.
- **Cheia `event_count` nu e normalizată.** `event_count` grupează exact (`terms` pe `.keyword`), deci `Admin` și `admin` sunt pentru el grupuri diferite, iar cheia lui de cooldown folosește valorile exacte (`str(v)`). Pentru el e consecvent. Diferența față de `temporal` (care le unește) exista dinainte, iar etapa 5 n-a schimbat-o.
- **Mesajul de eroare.** În `failures` se scrie `str(err)`. Pentru unele excepții textul e scurt și fără tip: un `KeyError` pe cheia `refs` dă doar `'refs'`. E același format ca la celelalte reguli.
- **`REPORTED_SKIPS` trăiește cât programul.** După o repornire, motivele se afișează din nou o dată, ceea ce e și util: e primul lucru văzut la pornire.
- **Etapa 6:** scriptul de test din proiect (`test_temporal.py`).
