# Grupare fără diferențe de litere mari/mici: pasul 3, afișarea scrierii originale

**Pasul 2** a mutat gruparea pe `<câmp>.lower`. Grupurile sunt acum corecte, dar cheia unui grup vine din OpenSearch cu litere mici (`c:\windows\system32\svchost.exe`). Un analist se așteaptă să vadă valoarea cum apare în evenimente. **Pasul 3** pune în alertă scrierea originală și normalizează cheia de cooldown pentru `event_count`.

---

## 1. Teoria

### 1.1 `top_hits`: un document din fiecare grup
`top_hits` e o sub-agregare care întoarce, pentru fiecare grup, **documente întregi** din acel grup. Cu:
- `size: 1`: un singur document;
- `sort: @timestamp asc`: cel mai vechi, adică primul eveniment al grupului;
- `_source.includes`: doar câmpurile din `group-by`, ca răspunsul să rămână mic;

primim primul eveniment al fiecărui grup, cu valorile **exact cum au fost scrise**. E metoda folosită în SIEM-uri: grupezi pe valoarea normalizată și afișezi o valoare reală din grup.

Exemplu de cerere (valoare reală, `Repeated Process Access Detected`):

```json
"correlation_buckets": {
  "multi_terms": {"terms": [{"field": "SourceImage.lower"}, {"field": "TargetImage.lower"}], "size": 1000, "min_doc_count": 20},
  "aggs": {"display": {"top_hits": {"size": 1, "sort": [{"@timestamp": {"order": "asc"}}],
                                    "_source": {"includes": ["SourceImage", "TargetImage"]}}}}
}
```

### 1.2 Siguranța valorii afișate
Valoarea din primul eveniment se folosește doar dacă, ignorând literele mari și mici, e **aceeași** cu cheia grupului. Dacă documentul nu are câmpul, dacă valoarea e o listă sau dacă răspunsul nu conține `top_hits`, rămâne cheia cu litere mici. Alerta nu poate afișa niciodată o valoare din alt grup.

### 1.3 Cheia de cooldown trebuie normalizată
Scrierea afișată vine din **primul eveniment al ferestrei**. Fereastra se mută la fiecare tick, deci primul eveniment se poate schimba, iar odată cu el și scrierea:
- la 02:57: `C:\windows\System32\svchost.exe`;
- la 02:59: `C:\windows\system32\svchost.exe`.

Dacă cheia de cooldown ar folosi valoarea afișată (`str(v)`), cele două scrieri ar avea **cooldown-uri diferite**, iar același grup ar fi alertat din nou. Cheia folosește acum `normalize(v)` (litere mici, fără spații la capete), exact ca `temporal_cooldown_key` pentru regulile temporale.

---

## 2. Codul

### 2.1 `translator.py`: `source_field(aggregation_field)`
Numele câmpului din document pentru un câmp de grupare:

| Intrare | Rezultat |
|---|---|
| `TargetImage.lower` | `TargetImage` |
| `host.name.lower` | `host.name` |
| `Hostname.keyword` | `Hostname` |
| `EventID` | `EventID` |

### 2.2 `temporal.py`: funcțiile comune

| Funcția | Ce face |
|---|---|
| `display_aggregation(fields, time_field)` | construiește `top_hits` de la 1.1 |
| `source_value(source, path)` | citește un câmp din `_source`, fie plat (`{"host.name": ...}`), fie imbricat (`{"host": {"name": ...}}`) |
| `display_values(bucket, fields, key_values)` | întoarce valorile primului eveniment, cu verificarea de la 1.2 |
| `time_aggregations(time_field, fields=None)` | sub-agregările `first_seen` / `last_seen`; cu `fields`, adaugă și `display` |

`display_values` pe un exemplu real:

```
key_values = ["c:\windows\system32\svchost.exe", "c:\windows\system32\svchost.exe"]   (cheia bucket-ului)
primul eveniment: SourceImage "C:\windows\system32\svchost.exe", TargetImage "C:\windows\System32\svchost.exe"
rezultat   = ["C:\windows\system32\svchost.exe", "C:\windows\System32\svchost.exe"]
```

Unde se folosește:
- `atomic_ref_query` / `atomic_ref_groups`: regulile atomice referite de o regulă temporală;
- `histogram_query` / `histogram_groups`: corelațiile referite (lanțuri). Prima găleată a unui grup e cea mai veche (`composite` sortează după `f0, f1, …`, apoi după `t`), deci se păstrează scrierea celui mai vechi eveniment.

### 2.3 `value_count.py`
`value_count_query` cere `time_aggregations(time_field, fields)`, iar `value_count_groups` trece cheia prin `display_values`.

### 2.4 `main.py`: `event_count`

| Funcția | Ce face |
|---|---|
| `event_count_fields(aggregation)` | citește câmpurile de grupare din `query_body` (`multi_terms` → listă, `terms` → un câmp, `value_count` → `[]`) |
| `event_count_query(rule, window)` | cererea regulii pe `[E − L, E)`, cu sub-agregarea `display` adăugată la `correlation_buckets` |
| `bucket_with_display_key(bucket, fields)` | copia bucket-ului, cu cheia înlocuită de valorile primului eveniment |

În `run_window`:
- cererile `event_count` se construiesc cu `event_count_query`;
- fiecare bucket trece prin `bucket_with_display_key`;
- cheia de cooldown folosește `normalize(v)` (secțiunea 1.3).

---

## 3. Testele (valori reale)

### 3.1 Ziua de validare, comparată exact cu `expected.json`
Index temporar creat cu templateul, cu cele 90 de evenimente. Regulile setului au fost importate cu planuri pe `.lower`, apoi `run_window` a rulat pe 891 de ferestre (355 s).

```
alerts produced 28 | expected.json 28
identical WITH case (exact spelling): True
 08:05 Failed logon followed by privileged logon   {'user': 'alice', 'Hostname': 'WS01'}
 10:04 Failed logon followed by privileged logon   {'user': 'Carol', 'Hostname': 'WS03'}
 12:05 Account tampering on host                   {'Hostname': 'SRV03'}
 22:06 Account tampering on host                   {'Hostname': 'SRV04'}
```

La pasul 2, aceleași alerte aveau `ws01`, `carol`, `srv03`. Acum scrierea e cea din evenimente, iar comparația cu `expected.json` (scris de mână, cu literele originale) e **exactă**, inclusiv literele. S15 (`SRV04` / `srv04` / `Srv04`) dă o singură alertă, `SRV04`, adică scrierea primului eveniment (22:01, 4720).

### 3.2 APT29, fereastra 02:55:26 → 02:57:26
Evenimentele dintre 02:47:26 și 02:57:26 (4983) au fost copiate cu `_reindex` din `windows-events` într-un index temporar creat cu templateul. Pe ele au rulat regulile `event_count` reale din `rules.db`, trecute în memorie pe `.lower`.

| | Înainte (`.keyword`) | Acum (`.lower` + afișare) |
|---|---|---|
| Alerte `Repeated Process Access` pentru svchost → svchost | **2**: `System32` (1132) și `system32` (98) | **1**: `event_count` **1230** |
| Valoarea afișată | — | `C:\windows\system32\svchost.exe` → `C:\windows\System32\svchost.exe` |
| `Repeated External Remote SMB Logons` (`NEWYORK$`) | 8 | 8 (neschimbat) |

1230 = 1132 + 98: cele două scrieri sunt acum numărate împreună, în OpenSearch.

Indexurile și templateurile temporare au fost șterse; `windows-events`, `hids-alerts` și `rules.db` nu au fost modificate.

---

## 4. Cost
`top_hits` adaugă, pentru fiecare grup din răspuns, citirea unui document cu 1–2 câmpuri.
- La `event_count`, sub-agregarea rulează doar pe grupurile care trec de prag (`min_doc_count`), adică exact cele care dau alertă.
- La histograme, rulează pe fiecare pereche (grup, găleată de timp). Pe ziua de validare, durata a rămas ~6 minute, ca înainte.
