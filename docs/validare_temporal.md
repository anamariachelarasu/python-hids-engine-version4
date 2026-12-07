# Validarea corelațiilor temporale (etapele 3, 4 și 5)

Întrebarea: **cum testez codul scris și de unde știu că funcționează?**

Răspunsul scurt: am construit un set de date cu răspuns cunoscut dinainte. Trei comenzi compară cu acel răspuns ce produc `temporal.py` (etapele 3–4) și scheduler-ul din `main.py` (etapa 5):

```powershell
python modules/parser/validate_temporal.py
```
```powershell
python modules/parser/validate_temporal.py --opensearch
```
```powershell
python modules/parser/validate_temporal_mutations.py
```

Comenzile se rulează din folderul proiectului (detalii în §3). Toate se termină cu `OK` și cod de ieșire 0 când totul e corect.

Toate valorile din acest document sunt copiate din rulări reale.

---

## 1. Teoria: de unde știm că un cod funcționează?

### 1.1 Un test este o comparație cu un „oracol”

Un program nu poate fi „verificat” în gol. Îl putem doar **compara** cu ceva despre care știm că e corect. Acel „ceva” se numește *oracol*: o sursă independentă a răspunsului corect.

Un test bun are trei proprietăți:

1. **Oracolul e independent de cod.** Dacă răspunsul „corect” e calculat tot de `temporal.py`, testul trece mereu, chiar dacă codul e greșit.
2. **Cazurile sunt alese la margini.** Majoritatea greșelilor din codul cu ferestre de timp sunt „off by one”: `<` în loc de `<=`, un tick în plus sau în minus. Ele se văd doar când un eveniment cade *exact* pe marginea ferestrei.
3. **Testul poate eșua.** Un test care nu eșuează niciodată nu dovedește nimic. Asta se verifică introducând intenționat greșeli (§1.3).

### 1.2 Trei oracole independente

| Oracol | Ce este | Ce prinde | Ce NU prinde |
|---|---|---|---|
| **1. Așteptări scrise de mână** (`expected.json`) | Pentru 39 de ferestre alese, am calculat pe hârtie ce alerte trebuie să apară, cu ce `group_key`, `event_count`, `rules_matched`. Plus lista celor 28 de alerte livrate de scheduler într-o zi | Greșeli de semantică: margini, alias, proiecție, condiție, valori afișate în alertă, cooldown | Doar ferestrele alese; un calcul de mână greșit (riscul e redus de oracolul 2) |
| **2. Evaluatorul de referință** (sweep-ul) | A doua implementare, foarte simplă, a acelorași definiții: aplică formula literal, tick cu tick, pe evenimente în Python. Fără histogramă, fără agregări, fără pagini | **Orice** tick al zilei, pentru 4 setări de scheduler (10012 evaluări) | Folosește același plan produs de import (o greșeală de import consecventă nu se vede aici, dar se vede la oracolul 1) |
| **3. OpenSearch real** (`--opensearch`) | Aceleași verificări, dar cererile ajung la un index real, iar alertele scheduler-ului la un index de alerte real | Că **cererile** sunt corecte: `query_string`, `range`, `composite` cu `terms` + `date_histogram` + `offset`, paginarea `after_key`, `min`/`max`, `multi_terms`, `_bulk` cu `_id` fix | Comportamentul la volum mare (setul are 90 de evenimente) |

De ce trei oracole? Fiecare acoperă punctul orb al celuilalt:
- **Așteptările de mână** sunt singurul loc unde un om verifică definiția însăși. Ele sunt însă puține.
- **Referința** verifică totul, dar e tot cod.
- **Offline**, cererile sunt imitate de `MemorySearch`. Doar OpenSearch real dovedește că OpenSearch înțelege cererile la fel.

**Cele trei verificări ale scriptului** folosesc aceste oracole:

| Verificare | Ce cod rulează | Oracolul |
|---|---|---|
| 1. verificările de mână | `temporal.evaluate_temporal`, la 39 de ferestre | 1 |
| 2. sweep-ul | `temporal.evaluate_temporal`, la fiecare tick al zilei | 2 |
| 3. scheduler-ul (etapa 5) | `main.run_window`, pentru fiecare fereastră de 60 s a zilei, cu **toate** regulile și același dicționar de cooldown | 1 (lista celor 28 de alerte) **și** 2 (referința + cooldown-ul aplicat literal) |

Verificarea 3 prinde ce nu pot prinde primele două, pentru că ele nu rulează `main.py`: împărțirea regulilor după tip, cooldown-ul, motivul de sărire afișat o singură dată și livrarea alertelor. Detalii în [etapa5_integrare_explicat.md](etapa5_integrare_explicat.md).

### 1.3 Testul testelor: mutațiile

Cum știm că setul de date e „destul de bun”? Facem noi greșelile. O **mutație** este o greșeală mică și tipică, scrisă într-o *copie* a lui `temporal.py` sau `main.py`, încărcată în memorie (fișierul de pe disc nu se schimbă). Apoi rulăm toată validarea (cele trei verificări) pe copie:
- validarea **eșuează** → mutația e *prinsă*: setul de date vede acest tip de greșeală;
- validarea **trece** → setul de date e orb la ea: lipsește un scenariu.

Rezultatul real (`validate_temporal_mutations.py`):

| Mutație | Ce schimbă | Verificări eșuate | Diferențe sweep | Probleme scheduler | |
|---|---|---|---|---|---|
| M1 | `temporal.py`: `"lt"` → `"lte"` în `events_filters` (capătul ferestrei inclus) | S1-a S5-a S10-c | 26 | 64 | prinsă |
| M2 | `temporal.py`: `owner_tick - owner_window < child_tick` → `<=` (tick-ul E − L inclus) | S12-b | 23 | 2 | prinsă |
| M3 | `temporal.py`: `child_tick <= owner_tick` → `<` (tick-ul E exclus) | S6-b S14-a | 8 | 12 | prinsă |
| M4 | `temporal.py`: `normalize(value)` → `str(value)` (chei nenormalizate) | S3-a S15-a S15-b | 65 | 4 | prinsă |
| M5 | `temporal.py`: `offset_ms = 0` (histogramă fără offset) | S13-a | 1 | 0 | prinsă |
| M6 | `temporal.py`: granularitatea = L în loc de `gcd(Δ, L)` | S6-c S8-a S10-a S10-e S13-a | 158 | 6 | prinsă |
| M7 | `temporal.py`: L = timespan, ignorând pasul schedulerului | S14-a | 2 | 0 | prinsă |
| M8 | `temporal.py`: suma count-urilor în loc de cel mai puternic (`keep_strongest`) | S6-c S10-d S11-a S11-b | 0 | 0 | prinsă |
| M9 | `temporal.py`: un tick de copil în minus | S8-a S10-a S10-e S13-a | 20 | 0 | prinsă |
| M10 | `main.py`: regulile `temporal` puse la „sărite” | – | 0 | 43 | prinsă |
| M11 | `main.py`: `REPORTED_SKIPS.add` lipsă (motivul afișat la fiecare fereastră) | – | 0 | 2 | prinsă |
| M12 | `main.py`: cheia de cooldown cu valorile afișate, nenormalizate | – | 0 | 2 | prinsă |
| M13 | `main.py`: `lookback = 0` (fără cooldown pentru `temporal`) | – | 0 | 414 | prinsă |
| M14 | `main.py`: aceeași cheie de cooldown pentru toate regulile | – | 0 | 10 | prinsă |

M5, M7, M8 și M9 nu schimbă alertele **livrate** în ziua setului (0 probleme scheduler), pentru că verificarea 3 rulează cu Δ = 60 s și tick-uri pe minut fix:
- M5 contează doar la tick-uri care nu sunt pe minut fix;
- M7 contează doar la Δ = 420 s;
- M8 schimbă cifrele (`event_count`), nu grupurile;
- M9 schimbă tick-uri la care grupul e oricum în cooldown (de exemplu `grace` la 15:14, alertat deja la 15:13).

Verificările 1 și 2 le prind. Invers, M10–M14 sunt văzute **numai** de verificarea 3. M12 e prinsă doar datorită scenariului S15 (aceeași gazdă scrisă `SRV04`, `srv04`, `Srv04`).

**Important:** la prima rulare, mutațiile **M2, M5 și M7 NU au fost prinse.** Setul avea atunci 11 scenarii (S1–S11). Analiza a arătat de ce:
- **M5:** cu ticuri pe minut fix, `offset` e oricum 0, deci greșeala nu are efect.
- **M7:** niciun brute-force nu se întindea pe mai mult de 5 minute, dar mai puțin de 7.
- **M2:** marginea E − L a copilului se vede doar într-un lanț imbricat (explicat la §2.6).

Am adăugat scenariile S12, S13 și S14 special pentru ele. Ăsta e rostul mutațiilor: arată *unde* setul de date e slab.

M8 e prinsă doar de oracolul 1, prin `event_count`. Sweep-ul compară doar *care* grupuri declanșează, nu cifrele. De aceea are 0 diferențe la M8.

### 1.4 Ce NU dovedește validarea

- **Validarea dovedește că „codul = definiția”, nu că „definiția = ce vrei tu”.** Dacă regula (E − L, E] ar fi greșit aleasă, toate oracolele ar fi de acord pe greșeală. Singurul loc unde un om judecă definiția sunt scenariile din §2.3. Merită citite cu ochi critic.
- **Câmpuri text.** `MemorySearch` compară valorile exact (fără litere mari/mici). OpenSearch împarte câmpurile text în cuvinte, deci `Channel:("Security")` ar găsi și `"Microsoft-Windows-Security-Auditing"`. Setul nu are astfel de valori. Pentru reguli cu wildcard-uri sau regex, modul offline refuză explicit și cere `--opensearch`.
- **Volum.** 90 de evenimente nu testează performanța și nici limita de `MAX_COMPOSITE_PAGES`. Paginarea în sine e exersată cu `--page-size 1`.
- **Defectele.** În setul de date nu eșuează nimic: OpenSearch răspunde mereu și primește toate alertele. Eșecurile unei reguli, livrarea eșuată și reluarea ferestrei au fost testate separat, cu conectori care simulează defectele (vezi [etapa5_integrare_explicat.md](etapa5_integrare_explicat.md), §4.3).
- **Bucla din `main()`** (checkpoint, `--lag`, așteptarea până la fereastra următoare) nu e rulată. Verificarea 3 apelează direct `run_window`, cum o face bucla.

---

## 2. Setul de date

### 2.1 Fișierele

```
data/validation/temporal/
├── rules/                       regulile Sigma ale setului (importate într-o bază TEMPORARĂ, nu în data/rules.db)
│   ├── failed_logon.yml  privileged_logon.yml  user_created.yml  group_member_added.yml  log_cleared.yml
│   └── correlation/
│       ├── many_failed.yml  fail_then_privileged.yml  account_tampering.yml
│       ├── bf_then_privileged.yml  host_compromise.yml
│       └── accounts_per_host.yml   (value_count: trebuie sărită, etapa 5)
├── events.jsonl                 90 de evenimente Windows, un JSON pe linie (formatul din data/events)
└── expected.json                cele 39 de verificări + configurația sweep-ului + alertele scheduler-ului
modules/parser/validate_temporal.py            validarea (offline sau --opensearch)
modules/parser/validate_temporal_mutations.py  testul testelor
```

### 2.2 Regulile

| Nume | Tip | Ce detectează | timespan → L (Δ = 60 s) |
|---|---|---|---|
| `failed_logon` | atomică | 4625, logon eșuat (contul în `TargetUserName`) | – |
| `privileged_logon` | atomică | 4672, privilegii speciale (contul în `SubjectUserName`) | – |
| `user_created` | atomică | 4720, cont creat | – |
| `group_member_added` | atomică | 4732, membru adăugat într-un grup | – |
| `log_cleared` | atomică | 1102, jurnalul de securitate șters | – |
| `many_failed` | event_count | ≥ 5 `failed_logon` pentru același (`TargetUserName`, `Hostname`) | 5m → 300 s |
| `fail_then_privileged` | temporal, etapa 3 | `failed_logon` + `privileged_logon`, group-by `user` + `Hostname`, **alias** `user` | 10m → 600 s |
| `account_tampering` | temporal, etapa 3 | **2 din 3**: `user_created`, `group_member_added`, `log_cleared` pe același `Hostname` | 15m → 900 s |
| `bf_then_privileged` | temporal, etapa 4 | `many_failed` (corelație!) + `privileged_logon`, alias `user` | 10m → 600 s |
| `host_compromise` | temporal, etapa 4, **lanț pe 2 niveluri** | `bf_then_privileged` + `log_cleared`, group-by `Hostname` | 30m → 1800 s |
| `accounts_per_host` | value_count, etapa 5 | ≥ 3 conturi `TargetUserName` diferite cu logon eșuat pe același `Hostname`. Tipul nu e suportat: importul pune `skip_reason`, iar scheduler-ul trebuie să o sară și să afișeze motivul o singură dată | 10m |

Planurile produse de import (valori reale):

```
fail_then_privileged : lookback 600,  condition {"op": "gte", "count": 2}
account_tampering    : lookback 900,  condition {"op": "gte", "count": 2}
bf_then_privileged   : lookback 600,  condition {"op": "gte", "count": 2}   refs: correlation "Many failed logons" project [0, 1] + atomic 4672
host_compromise      : lookback 1800, condition {"op": "gte", "count": 2}   refs: correlation "Brute force followed by privileged logon" project [1] + atomic 1102
```

Alias-ul este realist. La 4625 contul atacat e în `TargetUserName`. La 4672 contul care primește privilegiile e în `SubjectUserName`. Fără alias, cele două nu s-ar putea lega.

### 2.3 Scenariile

Fiecare scenariu are **ora lui** pe 2026-03-02 și **utilizatori și gazde proprii**. Cel mai lung „braț” înapoi în timp este 30m + 10m + 5m = 45m (`host_compromise` → `bf_then_privileged` → `many_failed`), deci scenariile nu se văd unele pe altele. În plus există 6 evenimente de „zgomot” (4624/4634), pe care nicio regulă nu le potrivește.

| Scenariu | Ora | Cine | Ce testează | Verificări |
|---|---|---|---|---|
| S1 | 08 | alice / WS01 | caz pozitiv cu alias; **ambele margini** ale lui [E − L, E) | S1-a…d |
| S2 | 09 | bob / WS02 | o singură regulă; alt utilizator (robert); 4672 pe canalul `Application` (nu e potrivit de regulă) | S2-a, b |
| S3 | 10 | Carol/WS03 vs CAROL/ws03 | normalizarea cheii; alerta arată valorile primei reguli | S3-a |
| S4 | 11 | dave / WS04 | un 4672 **fără** câmpul alias (`SubjectUserName`) nu intră în niciun grup | S4-a |
| S5 | 12 | SRV01, SRV02, SRV03 | condiția „gte 2 din 3”; `rules_matched` crește 2 → 3 și apoi scade | S5-a…d |
| S6 | 13 | erin / DC02 | înlănțuire; copilul declanșează **exact la E** (inclus) | S6-a…d |
| S7 | 14 | frank / DC03 | doar 4 eșecuri: `many_failed` nu declanșează, regula simplă da | S7-a, b |
| S8 | 15 | grace / DC04 | copilul a declanșat „prea devreme”: **E − L exclus** | S8-a…c |
| S9 | 16 | henry / DC05 | 5 eșecuri împrăștiate pe 8 minute: niciodată 5 în 5 minute | S9-a, b |
| S10 | 17 | ivan / DC06 (+ DC07) | **lanț imbricat**; marginile lui (E − 30m, E] | S10-a…f |
| S11 | 18 | kim + leo / DC08 | două chei (user, host) **proiectate** pe aceeași gazdă → o singură alertă | S11-a, b |
| S12 | 19 | mia / DC09 | marginea E − L **în interiorul** unui lanț imbricat (M2) | S12-a, b |
| S13 | 20 | nina / DC10 | ticuri care **nu** cad pe minut fix: `offset`-ul histogramei (M5) | S13-a, b |
| S14 | 21 | olga / DC11 | `--interval 420`: L = max(timespan, Δ) (M7) | S14-a, b |
| S15 | 22 | SRV04 / srv04 / Srv04 | aceeași gazdă scrisă în trei feluri: valorile afișate se schimbă de la `SRV04` la `srv04`, dar cheia de cooldown nu (M12, etapa 5) | S15-a, b |

Pentru verificarea 3, `expected.json` → `scheduler` are în plus lista celor **28 de alerte** livrate într-o zi (07:50 – 22:40, ferestre de 60 s), fiecare cu tick-ul, regula și grupul, de exemplu `["2026-03-02T13:04:00.000Z", "bf_then_privileged", ["erin", "DC02"]]`, și lista regulilor care trebuie sărite (`Many accounts failing on one host`).

Fiecare verificare din `expected.json` are un câmp `why` cu motivul, de exemplu:

```json
{"id": "S8-b", "rule": "bf_then_privileged", "window_end": "2026-03-02T15:15:00.000Z",
 "why": "the last tick of many_failed (15:05) = E - 10m, excluded from (15:05, 15:15]",
 "alerts": []}
```

### 2.4 Exemplu lucrat pas cu pas: S8 („copilul a declanșat prea devreme”)

Evenimentele lui grace pe DC04:

```
15:00:10  15:00:20  15:00:30  15:00:40  15:00:50   5 × 4625 (failed_logon)
15:12:00                                            1 × 4672 (privileged_logon)
```

**Pasul 1: când declanșează `many_failed`** (≥ 5 în [e − 5m, e)):

| tick e | fereastra | evenimente | declanșează? |
|---|---|---|---|
| 15:00 | [14:55, 15:00) | 0 | nu |
| 15:01 | [14:56, 15:01) | 5 | **da** |
| 15:02 … 15:05 | … [15:00, 15:05) | 5 | **da** |
| 15:06 | [15:01, 15:06) | 0 | nu |

Evaluatorul de referință spune exact același lucru (valoare reală a lui `ReferenceEvaluator.fires`):

```
"15:00": [],  "15:01": [["grace","dc04"]],  ...,  "15:05": [["grace","dc04"]],  "15:06": [],  "15:07": []
```

**Pasul 2: `bf_then_privileged` la E.** `many_failed` contează dacă a declanșat la un tick din (E − 10m, E]. `privileged_logon` contează dacă are un eveniment în [E − 10m, E).

| E | ticuri copil în (E−10m, E] | 4672 în [E−10m, E) | alertă? | verificare |
|---|---|---|---|---|
| 15:13 | (15:03, 15:13] → 15:04, 15:05 ✓ | [15:03, 15:13) ✓ | da | – |
| 15:14 | (15:04, 15:14] → 15:05 ✓ | [15:04, 15:14) ✓ | **da** | S8-a |
| 15:15 | (15:05, 15:15] → **nimic** (15:05 = E − 10m, exclus) | ✓ | **nu** | S8-b |

**Pasul 3: contrastul cu regula simplă.** `fail_then_privileged` la 15:13 caută eșecuri în [15:03, 15:13). Eșecurile sunt la 15:00, deci nu e alertă (S8-c). Regula înlănțuită „își amintește” brute-force-ul mai mult: 10m (părinte) + 5m (copil).

Alerta reală de la S8-a:

```json
{"group_key": {"user": "grace", "Hostname": "DC04"},
 "event_count": 6,
 "summary_data": {"correlation_type": "temporal", "condition": "gte 2", "rules_matched": 2, "rules_total": 2,
   "matched_rules": [
     {"rule_id": "Many failed logons", "event_count": 5, "first_seen": "2026-03-02T15:00:10.000Z", "last_seen": "2026-03-02T15:00:50.000Z"},
     {"rule_id": "6a1c2f3e-7b8d-4e10-9a00-00000000a002", "event_count": 1, "first_seen": "2026-03-02T15:12:00.000Z", "last_seen": "2026-03-02T15:12:00.000Z"}],
   "first_seen": "2026-03-02T15:00:10.000Z", "last_seen": "2026-03-02T15:12:00.000Z"}}
```

`event_count` 6 = 5 (cel mai puternic count al lui `many_failed`) + 1 (4672).

### 2.5 S13: de ce contează `offset`-ul histogramei

`main.py` pornește de la `now - lag`, deci ticurile lui sunt rar pe minut fix. S13 folosește E = 20:14:17.250. Evenimentele lui nina: 4625 la 20:00:30, 20:01, 20:02, 20:03, 20:04 și un 4672 la 20:10.

Valori reale din cererea trimisă:

```
epoch_ms(E) = 1772482457250        offset = 1772482457250 % 60000 = 17250
"t": {"date_histogram": {"field": "@timestamp", "fixed_interval": "60s", "offset": "17250ms"}}
"range": {"@timestamp": {"gte": "2026-03-02T20:00:17.250Z", "lt": "2026-03-02T20:14:17.250Z"}}
```

Găleți (bucket-uri) reale pentru nina, primite înapoi:

```
20:00:17.250 → 2 evenimente (20:00:30, 20:01:00)
20:01:17.250 → 1   20:02:17.250 → 1   20:03:17.250 → 1
```

Fereastra tick-ului copil 20:05:17.250 este [20:00:17.250, 20:05:17.250). Ea e formată exact din aceste 4 găleți, cu **5** evenimente, deci `many_failed` declanșează și alerta apare.

**Fără offset (mutația M5)** gălețile ar începe pe minut fix: 20:00:00, 20:01:00, … `window_summary` ia gălețile care *încep* în [20:00:17.250, 20:05:17.250). Găleata 20:00:00, care conține evenimentul de la 20:00:30, începe înainte de fereastră și e pierdută. Rămân **4** evenimente, deci nu e alertă. Ieșirea reală a validării cu M5:

```
FAIL S13-a  bf_then_privileged    E=20:14:17.250  no alert
       why this window: ticks at hh:mm:17.250: many_failed fires at 20:05:17.250 (window [20:00:17.250, 20:05:17.250) holds the 20:00:30 event). needs the histogram offset
       - missing alert for nina/DC10
FAIL   bf_then_privileged    890 ticks, 38 with alerts, 1 differences
         - 20:14:17.250 temporal.py [] reference [('nina', 'dc10')]
```

### 2.6 S12: de ce marginea E − L se vede doar într-un lanț imbricat

Mutația M2 schimbă `<` în `<=` în `chained_activity`, adică include tick-ul copil aflat exact la E − L. La prima rulare nu a fost prinsă, deși S8-b testa exact marginea E − L. Motivul:

- Când `bf_then_privileged` e evaluată **direct** (n = 1 tick), copilul primește `tick_count(600, 60) = 10` ticuri: E − 9m … E. **Tick-ul E − 10m nici nu e calculat**, deci comparația cu el nu are loc niciodată.
- Când `bf_then_privileged` e evaluată **în interiorul** lui `host_compromise` la E = 19:21, ea are 30 de ticuri (18:52 … 19:21). Copilul ei are 39 de ticuri (18:43 … 19:21). Pentru tick-ul bf 19:15, tick-ul copil 19:05 = 19:15 − 10m **există**. Abia aici contează `<`.

S12 e construit exact pe această margine:
- `many_failed` declanșează pentru mia la 19:01 … 19:05;
- 4672 apare la 19:14:30;
- jurnalul e șters la 19:20.

Corect, `bf_then_privileged` nu declanșează niciodată pentru mia: la 19:15, tick-ul 19:05 e exclus. Cu M2, ea „declanșează” la 19:15, dar numai în lanț. Atunci `host_compromise` dă alarme false la E = 19:21 … 19:43, adică **23 de ticuri**. Exact atâtea diferențe raportează sweep-ul pentru M2.

---

## 3. Cum rulezi

Din folderul proiectului (`python-hids-engine-version4-main`):

| Comandă | Ce face | Durată |
|---|---|---|
| `python modules/parser/validate_temporal.py` | offline: 39 de verificări + sweep (10012 evaluări) + scheduler (891 de ferestre) | ~10 s |
| `python modules/parser/validate_temporal.py --no-sweep` | fără sweep: verificările 1 și 3 | ~4 s |
| `python modules/parser/validate_temporal.py --no-scheduler` | fără verificarea 3 | ~6 s |
| `python modules/parser/validate_temporal.py --page-size 1` | offline, câte un grup pe pagină (exersează `after_key`) | ~11 s |
| `python modules/parser/validate_temporal.py --opensearch` | totul pe OpenSearch real (`config.json`), indexurile `hids-validation-temporal` și `hids-validation-alerts` | ~81 min (sweep-ul) |
| `python modules/parser/validate_temporal.py --opensearch --no-sweep` | verificările 1 și 3, pe OpenSearch real | ~6 min (344 s) |
| `python modules/parser/validate_temporal.py --opensearch --keep-index` | la fel, dar indexurile rămân, ca să le vezi în Dashboards | |
| `python modules/parser/validate_temporal_mutations.py` | testul testelor: 14 mutații, toate trebuie prinse | ~2 min |

Pentru `--opensearch`, containerul trebuie să ruleze:

```powershell
docker start hids-opensearch
```

Scriptul lucrează **numai** pe două indexuri ale lui:
- `hids-validation-temporal`, cu evenimentele setului;
- `hids-validation-alerts`, unde verificarea 3 livrează alertele. E creat de `init_index`, cu același mapping ca `hids-alerts`.

Le șterge și le recreează la fiecare rulare, ca evenimentele și alertele să nu fie încărcate de două ori. La final le șterge (fără `--keep-index`). Refuză orice nume de index care nu începe cu `hids-validation-`. `windows-events` și `hids-alerts` nu sunt atinse.

**Cum citești un FAIL:** linia arată ce a produs codul. Dedesubt apar motivul ferestrei (`why`) și diferențele, de exemplu `missing alert for nina/DC10` sau `erin/DC02: event_count 16, expected 6`. La sweep apare tick-ul și cele două răspunsuri: `temporal.py [...] reference [...]`. La scheduler apare alerta și cine o are, de exemplu `unexpected (expected.json does not have it): 22:17 account_tampering srv04`.

---

## 4. Codul explicat (`validate_temporal.py`)

### 4.1 Harta fișierului

| Secțiune | Funcții / clase | Rol |
|---|---|---|
| timp | `parse_time`, `to_ms`, `short_time`, `duration_ms` | conversii de timp |
| câmpuri | `without_keyword`, `event_value` | citirea unui câmp dintr-un eveniment |
| query_string | `tokenize_query`, `QueryParser`, `parse_query`, `query_matches` | ce evenimente potrivește o regulă, fără OpenSearch |
| motor offline | `MemorySearch` | răspunde la cererile lui `temporal.py` și `main.py` ca OpenSearch |
| oracolul 2 | `condition_holds`, `ReferenceEvaluator` | definițiile aplicate literal |
| setul de date | `import_dataset`, `load_rules`, `load_events` | import într-o bază temporară (regulile activate), citire evenimente |
| verificarea 1 | `group_label`, `comparable_group`, `compare_alerts`, `run_checks` | verificările scrise de mână |
| verificarea 2 | `run_sweep` | `temporal.py` vs referință, la fiecare tick |
| verificarea 3 | `OfflineConnector`, `scheduler_ticks`, `expected_stream`, `simulate_scheduler`, `compare_streams`, `run_scheduler` | `main.run_window` pe toată ziua |
| OpenSearch | `prepare_opensearch`, `count_validation_alerts`, `remove_validation_indices` | indexurile de validare |
| | `main` | argumentele și ordinea pașilor |

### 4.2 query_string offline

Importul transformă `detection` într-un text Lucene. Exemplu real:

```
Channel:("Security") AND (EventID:4625)
```

Ca să știm, fără OpenSearch, ce evenimente potrivește textul, îl citim în doi pași.

**`tokenize_query(text) -> List[Tuple[str, str]]`** taie textul în bucăți (tokeni). Valoare reală:

```python
[("field", "Channel"), ("(", "("), ("value", "Security"), (")", ")"), ("op", "AND"),
 ("(", "("), ("field", "EventID"), ("value", "4625"), (")", ")")]
```

`"EventID:4625"` e un singur cuvânt, dar devine două bucăți: câmpul (înainte de primul `:` neprotejat) și valoarea. Caracterele speciale (`* ? [ ] { } / ~ ^`) opresc execuția cu un mesaj clar:

```
ValueError: the offline search does not support '*' in: CommandLine:*mimikatz* (use --opensearch)
```

**`QueryParser`** construiește un arbore din tokeni. Gramatica, de la operatorul cel mai slab la cel mai tare, e scrisă în comentariul clasei: `OR` < `AND` (sau doi termeni alăturați) < `NOT` < paranteze / câmp. Fiecare nivel are propria metodă (`parse_or`, `parse_and`, `parse_not`, `parse_primary`). Tehnica se numește *recursive descent*. Arborele real (`Dict[str, Any]`):

```python
{"op": "and", "items": [{"op": "field", "field": "Channel", "values": ["Security"]},
                        {"op": "field", "field": "EventID", "values": ["4625"]}]}
```

**`query_matches(tree, event) -> bool`** parcurge arborele:
- `and`: toate ramurile trebuie să fie adevărate;
- `or`: măcar una;
- `not`: inversează;
- `field`: valoarea evenimentului trebuie să fie egală cu una din `values`, fără a ține cont de litere mari/mici.

Rezultate reale pe trei evenimente:

```
08:01:00  Security     4625  → True
08:04:00  Security     4672  → False   (alt EventID)
09:05:00  Application  4672  → False   (alt canal: S2)
```

### 4.3 `MemorySearch`: OpenSearch în memorie

`temporal.py` și `run_window` apelează doar `os_connector.search(index_name, body)`. Orice obiect cu o metodă `search` care răspunde în același format poate lua locul lui `OpenSearchConnector`. `search` face trei pași:
1. păstrează evenimentele care trec toate filtrele: `query_string` prin `query_matches`, apoi `range` cu `gte`/`lt`. Fiecare eveniment are un `_id` fix, `doc-1`, `doc-2`, ...;
2. pune primele `size` evenimente în `hits` (`{"_id", "_source"}`; 10 dacă cererea nu spune altfel, ca OpenSearch). De ele au nevoie regulile atomice din `run_window` (`size` 10000);
3. construiește agregarea:
   - cu `groups` (`temporal.py`, cu group-by): `composite_groups`;
   - cu `correlation_buckets` (regulile `event_count` din `run_window`): `correlation_buckets`, adică `terms`, `multi_terms` sau `value_count`, cu `min_doc_count` și `size`, cele mai mari găleți primele;
   - altfel (`temporal.py`, fără group-by): `metric_values`, adică `min`/`max`.

`composite_groups` imită OpenSearch astfel:
- **cheia** unui eveniment are câte o valoare pentru fiecare sursă:
  - `terms`: valoarea câmpului, fără `.keyword`;
  - `date_histogram`: începutul gălății, `((ms − offset) // interval) · interval + offset`;
- un eveniment **fără** valoare pentru o sursă nu intră în nicio găleată. Așa face și OpenSearch fără `missing_bucket`, iar S4 se bazează pe asta;
- gălețile se întorc **sortate după cheie**, câte `size` pe pagină, începând **după** `after`. `after_key` este cheia ultimei gălăți din pagină. Pagina goală nu are `after_key`.

Cererea reală pentru S8-a (prima din cele 4 cereri: histograma lui `many_failed`):

```json
{"size": 0,
 "query": {"bool": {"filter": [
    {"query_string": {"query": "Channel:(\"Security\") AND (EventID:4625)", "analyze_wildcard": true, "default_operator": "AND"}},
    {"range": {"@timestamp": {"gte": "2026-03-02T15:00:00.000Z", "lt": "2026-03-02T15:14:00.000Z"}}}]}},
 "aggs": {"groups": {
    "composite": {"size": 1000, "sources": [
        {"f0": {"terms": {"field": "TargetUserName.keyword"}}},
        {"f1": {"terms": {"field": "Hostname.keyword"}}},
        {"t": {"date_histogram": {"field": "@timestamp", "fixed_interval": "60s", "offset": "0ms"}}}]},
    "aggs": {"first_seen": {"min": {"field": "@timestamp"}}, "last_seen": {"max": {"field": "@timestamp"}}}}}}
```

Intervalul [15:00, 15:14) = [primul tick copil − 5m, E): 10 ticuri copil 15:05 … 15:14, fiecare cu fereastra lui de 5 minute.

Răspunsul real (găleata lui grace) și pagina a doua, goală:

```json
{"key": {"f0": "grace", "f1": "DC04", "t": 1772463600000}, "doc_count": 5,
 "first_seen": {"value": 1772463610000.0}, "last_seen": {"value": 1772463650000.0}}

after_key: {"f0": "grace", "f1": "DC04", "t": 1772463600000}
pagina 2:  {"aggregations": {"groups": {"buckets": []}}}      → fără after_key: gata
```

`1772463600000` ms = 15:00:00. Datele sunt în milisecunde, ca în OpenSearch.

### 4.4 `ReferenceEvaluator`: oracolul 2

Definițiile, aplicate literal (comentariul din cod):

```
L(regulă) = max(timespan, Δ)
atomica A „are” cheia k la E      dacă A are un eveniment al lui k cu  E − L(părinte) ≤ t < E
event_count C declanșează k la e  dacă numărul evenimentelor lui k în [e − L(C), e) respectă condiția
temporal T declanșează k la E     dacă numărul regulilor care „au” k respectă condiția; o corelație R
                                  „are” k dacă a declanșat, pentru o cheie proiectată pe k, la un tick e
                                  cu  E − L(T) < e ≤ E
```

Structurile de date:
- `self.matching: Dict[str, List[Tuple[datetime, dict]]]`: textul unei interogări → evenimentele pe care le potrivește, calculate o singură dată;
- `self.memory: Dict[Tuple[str, datetime], Set[Tuple[str, ...]]]`: (regulă, tick) → cheile care declanșează. Fără această memorie, `host_compromise` ar recalcula `many_failed` de 30 × 10 ori pe tick. După întrebările din §2.4 are 22 de intrări.

`fires(plan, tick)` întoarce un `Set[Tuple[str, ...]]` de chei normalizate. Valori reale pentru S8:

```
bf_then_privileged: "15:12": []  "15:13": [("grace","dc04")]  "15:14": [("grace","dc04")]  "15:15": []
keys_of_reference(ref many_failed,      15:15, 600 s) = []                    ← tick-ul 15:05 e exclus
keys_of_reference(ref privileged_logon, 15:15, 600 s) = [("grace", "dc04")]
```

La 15:15 doar o regulă din 2 „are” cheia, deci nu e alertă.

`keys_of_reference` pentru o corelație merge înapoi tick cu tick: `child_tick = E, E − Δ, E − 2Δ, …` **cât timp** `child_tick > E − L`. Marginea E − L e exclusă direct din condiția buclei. Nu există histogramă și nici `tick_count`. Asta e independența față de `temporal.py`.

### 4.5 Oracolul 1: `compare_alerts` și `run_checks`

**`comparable_group(group_key) -> Tuple[Tuple[str, str], ...]`** face ca același grup, scris diferit, să dea aceeași valoare:

```python
comparable_group({"user": "Carol", "Hostname": "WS03"}) = (("hostname", "ws03"), ("user", "carol"))
```

**`compare_alerts(expected_alerts, alerts) -> List[str]`** întoarce lista diferențelor. Lista goală înseamnă PASS. Verifică:
1. alertele lipsă și cele în plus;
2. `group_key` **exact** (S3: alerta trebuie să arate `Carol`/`WS03`, valorile primei reguli);
3. `event_count`, `rules_matched`, `first_seen`, `last_seen`, dacă verificarea le specifică.

Valori reale pentru S6-c:

```python
compare_alerts(S6-c, codul corect) = []
compare_alerts(S6-c, cu mutația M8) = ["erin/DC02: event_count 16, expected 6"]
```

La S6-c există 3 ticuri copil (15 = 5 + 5 + 5 cu suma). Corect este cel mai puternic: 5 + 1 = 6.

**`run_checks`** construiește, pentru fiecare verificare, fereastra schedulerului `(time_field, E − Δ, E)`, exact ca `main.py`. Δ este `step_seconds` din fișier (60) sau al verificării (S14-a: 420). Apoi apelează **funcția reală** `temporal.evaluate_temporal`. O excepție devine și ea FAIL, cu mesajul ei.

### 4.6 Oracolul 2 la lucru: `run_sweep`

Pentru fiecare variantă din `expected.json` → `sweep.variants`, pentru fiecare dintre cele 4 reguli și fiecare tick de la 07:50 (+ decalaj) la 22:40:
1. `wanted = reference.fires(plan, tick)`;
2. `produced` = cheile normalizate ale alertelor date de `temporal.evaluate_temporal`, în ordinea din `group_by`;
3. `produced != wanted` înseamnă o diferență.

Pentru fiecare variantă se creează un `ReferenceEvaluator` **nou**, pentru că L = max(timespan, Δ) depinde de Δ.

| Variantă | De ce |
|---|---|
| Δ = 60 s, ticuri pe minut fix | ca verificările de mână |
| Δ = 60 s, ticuri la hh:mm:17.250 | `main.py` pornește de la `now − lag`: offset-ul histogramei contează |
| Δ = 90 s | găleți de `gcd(90, 300) = 30` s |
| Δ = 420 s | 7m > 5m (`many_failed`): L = max(timespan, Δ) |

### 4.7 `--opensearch`: `prepare_opensearch`

1. Citește `config.json` prin `load_config()` (url, credențiale) și verifică `ping()`. Conectorul e creat cu `index_name = hids-validation-alerts`: acolo scriu `buffer_alert` și `flush`, **nu** în `config.alerts_index`.
2. Indexul de alerte: dacă există, îl șterge, apoi îl creează cu `init_index()` (mapping-ul lui `hids-alerts`).
3. Dacă `hids-validation-temporal` există (`HEAD`), îl șterge (`DELETE`).
4. Îl creează (`PUT`) **fără mapping**, cu 1 shard și 0 replici. OpenSearch ghicește tipurile (*dynamic mapping*), exact ca pentru `windows-events`:
   - șirurile devin `text` + `.keyword`;
   - `EventID` devine `long`;
   - `@timestamp` devine `date`.
5. Încarcă evenimentele cu funcția proiectului `ingest_file`, apoi face `_refresh`: documentele devin vizibile imediat, nu după ~1 s.
6. Verifică `_count` = 90. `ingest_file` nu raportează documentele respinse, iar astfel o respingere nu trece neobservată.

### 4.8 `validate_temporal_mutations.py`

- `MUTATIONS` este o listă de `(nume, fișier, text vechi, text nou)`. Fiecare text vechi trebuie să apară **exact o dată** în fișierul lui. Altfel scriptul se oprește: după o modificare a codului, o mutație care nu se mai aplică trebuie observată, nu ignorată.
- `mutated_module` citește sursa fișierului, înlocuiește textul și o execută (`exec`) într-un modul nou, doar în memorie.
- O mutație din `temporal.py` trebuie văzută și de verificarea 3. Dar `main.py` a importat funcțiile după nume (`from modules.parser.temporal import evaluate_temporal, lookback_seconds_of`), deci ar apela în continuare originalul. `engine_calling` creează o copie **nemodificată** a lui `main.py` și îi dă cele două funcții ale mutantului.
- `validate_with` pune temporar modulele în locul lui `validation.temporal` și `validation.engine`, rulează cele trei verificări offline, apoi pune înapoi originalele (`finally`).
- Întâi rulează codul **nemodificat**. Dacă el nu trece, rezultatele mutațiilor n-ar avea sens, iar scriptul se oprește.

### 4.9 Verificarea 3: `run_scheduler`

Face ce face bucla din `main()`, fără checkpoint și fără așteptare:

```python
for tick in ticks:                                            # 07:50, 07:51, ..., 22:40  (891)
    window = ("@timestamp", tick - 60 s, tick)
    stats, ok = engine.run_window(connector, index, executor, atomic_rules, correlation_rules, window, out,
                                  cooldowns, failures)        # același cooldowns pentru toată ziua
```

- **Regulile** vin din `RulesDB(...).get_active_rules(schema="native")`, împărțite în atomice și de corelație, ca în `main()`. De aceea `import_dataset` le activează: importul le adaugă cu `enabled = 0`.
- **`engine.REPORTED_SKIPS.clear()`** la început: mulțimea trăiește cât programul, iar `validate_temporal_mutations.py` rulează verificarea de 15 ori în același program.
- **`out`** e un `io.BytesIO`, un „fișier” în memorie. După fiecare fereastră se citesc liniile noi (de la poziția `out.tell()` de dinainte). Fiecare alertă de corelație devine o intrare `(tick, nume scurt, valori normalizate)`, de exemplu `(<13:04>, "bf_then_privileged", ("erin", "dc02"))`.
- **Ce se afișează** (`skipped: ...`, `failed: ...`) e capturat cu `contextlib.redirect_stdout` și numărat.
- **`OfflineConnector`** (offline) ține alertele livrate într-un dicționar `{_id: alertă}`. Un `_id` trimis de două ori ar suprascrie, ca în OpenSearch. Deci „95 de linii în fișier, 95 de documente” arată că fiecare alertă are `_id`-ul ei. Cu `--opensearch`, numărul vine din `_count` pe `hids-validation-alerts`.

`simulate_scheduler` e oracolul 2 pentru verificarea 3:

```python
for tick in ticks:
    for name in rules:
        for key in sorted(reference.fires(plan, tick)):
            if (name, key) in cooldown_end and tick < cooldown_end[(name, key)]:
                continue                                       # suprimată
            cooldown_end[(name, key)] = tick + reference.lookback(plan)
            stream.append((tick, name, key))
```

Nu folosește nimic din `main.py`: nici `temporal_cooldown_key`, nici `new_cooldowns`, nici livrarea. Fluxul produs trebuie să fie egal **și** cu el, **și** cu lista din `expected.json`.

---

## 5. Rezultate reale

Offline (`validate_temporal.py`), ultimele rânduri:

```
--- check 2: the sweep, temporal.py vs the reference evaluator at every tick
step 60 s, first tick 07:50: --interval 60, windows ending on whole minutes (the checks above)
PASS   fail_then_privileged  891 ticks, 77 with alerts, 0 differences
PASS   account_tampering     891 ticks, 30 with alerts, 0 differences
PASS   bf_then_privileged    891 ticks, 37 with alerts, 0 differences
PASS   host_compromise       891 ticks, 54 with alerts, 0 differences
step 60 s, first tick 07:50:17.250: ...
PASS   fail_then_privileged  890 ticks, 75 with alerts, 0 differences
PASS   account_tampering     890 ticks, 30 with alerts, 0 differences
PASS   bf_then_privileged    890 ticks, 38 with alerts, 0 differences
PASS   host_compromise       890 ticks, 54 with alerts, 0 differences
step 90 s, first tick 07:50: ...
PASS   fail_then_privileged  594 ticks, 51 with alerts, 0 differences
PASS   account_tampering     594 ticks, 20 with alerts, 0 differences
PASS   bf_then_privileged    594 ticks, 24 with alerts, 0 differences
PASS   host_compromise       594 ticks, 35 with alerts, 0 differences
step 420 s, first tick 07:50: ...
PASS   fail_then_privileged  128 ticks, 12 with alerts, 0 differences
PASS   account_tampering     128 ticks,  4 with alerts, 0 differences
PASS   bf_then_privileged    128 ticks,  7 with alerts, 0 differences
PASS   host_compromise       128 ticks,  4 with alerts, 0 differences

--- check 3: the scheduler, main.run_window for every 60 s window from 07:50 to 22:40 (891 windows)
rules: 5 atomic, 6 correlation
the alerts delivered (28):
  08:05  fail_then_privileged  alice/WS01
  10:04  fail_then_privileged  Carol/WS03
  12:05  account_tampering     SRV03
  ...
  13:04  many_failed           erin/DC02
  13:04  fail_then_privileged  erin/DC02
  13:04  bf_then_privileged    erin/DC02
  ...
  21:08  fail_then_privileged  olga/DC11
  22:06  account_tampering     SRV04
printed: skipped: Many accounts failing on one host | unsupported correlation type: value_count
windows 891, atomic alerts 67, correlation alerts 28, suppressed by the cooldown 223, failed 0, in the alerts index 95
PASS   the stream equals expected.json (28 alerts) and the reference + cooldown (28 alerts)

result: 39/39 hand-written checks passed, sweep: 10012 evaluations, 0 differences, scheduler: 28 alerts, 0 problems
OK
```

„with alerts” arată că sweep-ul nu compară doar liste goale. 54 de ticuri au alertă `host_compromise`, iar acolo lanțul pe 2 niveluri e exersat de fiecare dată. `account_tampering` are acum 30 de ticuri cu alertă, nu 15: S15 se declanșează de la 22:06 la 22:20.

La verificarea 3, cele 28 de alerte livrate provin din **251** de declanșări (tick × grup) ale celor 5 reguli de corelație: 223 au fost suprimate de cooldown.

| Rulare | Verificări de mână | Sweep | Scheduler | Timp |
|---|---|---|---|---|
| offline | 39/39 | 10012 evaluări, 0 diferențe | 28 alerte, 0 probleme | ~10 s |
| offline `--page-size 1` | 39/39 | 10012 evaluări, 0 diferențe | 28 alerte, 0 probleme | ~11 s |
| OpenSearch 2.18 (`--opensearch`) | 39/39 | 10012 evaluări, 0 diferențe | 28 alerte, 0 probleme, 95 de documente în `hids-validation-alerts` | ~81 min |
| mutații (`validate_temporal_mutations.py`) | 14/14 prinse | | | ~2 min (125 s) |

Pe OpenSearch, sweep-ul complet e lent. Fiecare evaluare face 4–6 cereri HTTP (două pagini pe regulă referită): 0,1 s pentru o regulă simplă, 0,3 s pentru `host_compromise`. Pentru o verificare rapidă pe OpenSearch folosește `--no-sweep`. Sweep-ul complet merită rulat înainte de a considera o etapă terminată.

În rularea completă, o cerere `_search` a depășit o dată timeout-ul de citire de 15 s al clientului. Pe ecran apare `WARNING:urllib3.connectionpool:Retrying ... Read timed out. (read timeout=15)`. Biblioteca HTTP a retrimis automat cererea, iar rezultatul a fost corect (0 diferențe). Un `_search` nu schimbă nimic în index, deci retrimiterea e sigură. Avertismentul arată că, sub încărcare, containerul local răspunde uneori lent, nu că validarea ar fi greșită.

Ce a dovedit rularea pe OpenSearch real, și nu putea dovedi modul offline:
- `composite` cu `date_histogram` + `offset` în milisecunde (`"17250ms"`) e acceptat și aliniază gălețile exact pe ticuri, inclusiv la hh:mm:17.250;
- câmpurile `.keyword` create de *dynamic mapping* există și grupează corect;
- un document fără `SubjectUserName` e ignorat de `composite` (S4);
- `Channel:("Security")` exclude canalul `Application` (S2);
- paginarea `after_key` funcționează și cu câte un singur grup pe pagină;
- verificarea 3 merge cap la cap pe OpenSearch: `run_window` pentru 891 de ferestre, cu 4 fire de execuție. `many_failed` folosește agregarea `multi_terms` reală (7 alerte, ca offline). Alertele ajung prin `_bulk`, cu `_id` fix, în `hids-validation-alerts`, creat de `init_index` cu mapping-ul lui `hids-alerts`. `_count` dă 95 de documente (67 atomice + 28 de corelație), exact câte linii a scris `run_window`. Mapping-ul acceptă deci și câmpurile alertelor de corelație (`group_key`, `summary_data`).

---

## 6. Cum folosești setul mai departe

- **După orice modificare** a lui `temporal.py` sau a lui `run_window` rulezi validarea offline (~10 s). Înainte de a considera o etapă gata, rulezi și `--opensearch` și mutațiile.
- **De ce verificarea 3 apelează `run_window` direct, nu `main.py --once`.** `--once` procesează toate ferestrele de la checkpoint până **acum**. Pornit de la `2026-03-02T07:50:00Z`, ar parcurge sute de mii de ferestre goale până azi. Bucla din `main()` doar apelează `run_window` fereastră după fereastră, cu același dicționar `cooldowns`, iar verificarea 3 face exact asta, pe ziua setului.
- **Un scenariu nou** se adaugă în patru pași:
  1. evenimentele, la o oră liberă (de exemplu 23:xx), cu utilizator și gazdă noi, în `events.jsonl`;
  2. verificările, cu `why` și alertele calculate **de mână**, în `expected.json` → `checks`;
  3. dacă e nevoie, prelungești `sweep.to` și `scheduler.to`;
  4. adaugi în `scheduler.alerts` alertele pe care scheduler-ul trebuie să le livreze (prima declanșare a fiecărui grup; repetările din fereastra de cooldown nu se scriu).

  Rulezi apoi validarea. Dacă verificarea nouă eșuează, fie calculul de mână e greșit, fie codul. Sweep-ul (și, la verificarea 3, simularea) spune care dintre ele: dacă referința e de acord cu codul, recalculează de mână.
- **O mutație nouă** (o greșeală la care te gândești) se adaugă în `MUTATIONS`. Dacă nu e prinsă, construiești un scenariu care să o prindă, ca S12–S14.
