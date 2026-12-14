# Rularea aplicației: comenzile esențiale

Toate comenzile se rulează în PowerShell, din folderul proiectului:

```powershell
cd D:\python-hids-engine-version4-main\python-hids-engine-version4-main
```

---

## 1. Pregătire (o singură dată)

**Dependențele Python:**
```powershell
pip install requests orjson pyyaml pysigma pysigma-backend-opensearch
```

**Containerele** (OpenSearch pe portul 9200, Dashboards pe 5601):
```powershell
docker compose up -d
```

---

## 2. La fiecare pornire a calculatorului

Containerele nu pornesc singure după o repornire a calculatorului.
```powershell
docker start hids-opensearch hids-dashboards
```
Verifici că OpenSearch răspunde (după 20–30 de secunde). Starea trebuie să fie `green` sau `yellow`:
```powershell
Invoke-RestMethod http://localhost:9200/_cluster/health
```
Lista indexurilor și numărul de documente:
```powershell
curl.exe -s "http://localhost:9200/_cat/indices?v&h=index,docs.count,health"
```

---

## 3. Regulile

**Importul** (după ce adaugi sau modifici reguli în `rules\sigma`, sau după o schimbare a codului de import). Regulile existente își păstrează starea; cele noi intră **dezactivate**.
```powershell
python -m modules.database.import_rules .\rules\sigma native
```

**Câte reguli sunt active:**
```powershell
python -c "from modules.database.rules_db import RulesDB; print(RulesDB().get_stats())"
```

**Activarea / dezactivarea unei reguli**, după titlu (`enabled=1` sau `0`):
```powershell
python -c "from modules.database.rules_db import RulesDB; print(RulesDB().set_rule_status(title='Titlul regulii', schema='native', enabled=1))"
```

**Dezactivarea regulilor prea lente** (lista din `disable_rules.py`):
```powershell
python -m modules.database.disable_rules
```

---

## 4. Evenimentele și motorul

### 4.1 Pe un set istoric (de exemplu APT29)
Prima rulare încarcă evenimentele și pornește motorul. Templateul indexului se creează automat **înainte** de încărcare, deci un `windows-events` nou primește `.lower` de la început.
```powershell
python -m modules.parser.main .\data\alerts --opensearch --ingest-file ".\data\events\apt29_evals_day1_manual_2020-05-01225525.json" --start-from 2020-05-02T02:55:26.493Z --checkpoint .\data\checkpoint_apt29.json --interval 120
```

Reguli:
- **Oprești cu Ctrl+C** după ultima fereastră care te interesează. **Nu folosi `--once`** pe date vechi: procesează fiecare fereastră până în prezent.
- **La o rulare nouă pe aceleași date, fără `--ingest-file`.** Încărcarea nu elimină duplicatele.
- **Ca să pornești din nou de la început,** ștergi checkpoint-ul (`--start-from` contează doar când nu există checkpoint):
```powershell
Remove-Item .\data\checkpoint_apt29.json
```
```powershell
python -m modules.parser.main .\data\alerts --opensearch --start-from 2020-05-02T02:55:26.493Z --checkpoint .\data\checkpoint_apt29.json --interval 120
```

### 4.2 În timp real
```powershell
python -m modules.parser.main .\data\alerts --opensearch
```

### 4.3 Opțiuni utile

| Opțiune | Implicit | Ce face |
|---|---|---|
| `--interval` | 60 | lungimea ferestrei și perioada, în secunde |
| `--workers` | 4 | câte cereri rulează în paralel |
| `--events-index` | `windows-events` | indexul cu evenimente |
| `--checkpoint` | `data/checkpoint.json` | fișierul cu poziția motorului |
| `--start-from` | `now` | de unde pornește, doar fără checkpoint |
| `--lag` | 5 | întârzierea de siguranță față de „acum”, în secunde |
| `--limit` | — | doar primele N reguli atomice (test rapid) |
| `--db-path` | `data/rules.db` | altă bază de reguli |
| `--schema` | `native` | `native` sau `ecs` |

---

## 5. Rezultatele

- **Fișierul rulării:** `data\alerts\alerts_<data_ora>.jsonl`.
- **Alerte pe tip și regulă**, din ultimul fișier:
```powershell
Get-Content (Get-ChildItem .\data\alerts\alerts_*.jsonl | Sort-Object LastWriteTime | Select-Object -Last 1).FullName | ConvertFrom-Json | Group-Object alert_type, rule_title | Sort-Object Count -Descending | Select-Object Count, Name
```
- **Câte alerte sunt în OpenSearch:**
```powershell
(Invoke-RestMethod http://localhost:9200/hids-alerts/_count).count
```
- **Dashboards:** http://localhost:5601, cu indexul `hids-alerts`.
- **Regulile care au eșuat:** `data\failed_rules\failed_windows_path.jsonl`.

---

## 6. Curățarea pentru o rulare de la zero
Oprește motorul înainte. Ștergerea nu se poate anula: evenimentele rămân în fișierele din `data\events`, iar alertele vechi în `data\alerts`.
```powershell
Invoke-RestMethod -Method Delete -Uri http://localhost:9200/windows-events
```
```powershell
Invoke-RestMethod -Method Delete -Uri http://localhost:9200/hids-alerts
```
```powershell
Remove-Item .\data\checkpoint_apt29.json
```
La următoarea pornire, `hids-alerts` e recreat cu mapping-ul lui, iar `windows-events` e recreat din template, cu `.lower`, la `--ingest-file`.

---

## 7. Întreținere

**Migrarea unui index de evenimente creat înainte de template.** Motorul afișează la pornire `Note: ... has no .lower fields yet`. Oprești motorul și rulezi:
```powershell
python -m modules.opensearch.migrate_events_index windows-events
```

**Raportul de acoperire** (ce reguli au evenimente potrivite; doar raport, nu schimbă regulile):
```powershell
python -m modules.parser.profile_data --only-enabled
```

**Revenirea la baza de reguli de dinainte de `.lower`:**
```powershell
Copy-Item .\data\rules_backup_before_lower.db .\data\rules.db -Force
```
