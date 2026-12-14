# Grupare fără diferențe de litere mari/mici: pasul 5, reimportul regulilor

Pașii 1–4 au pregătit datele și codul:
- `windows-events` are `<câmp>.lower` (pașii 1 și 4);
- codul alege `.lower` la import (pasul 2) și afișează scrierea originală (pasul 3).

Planurile din `rules.db` se calculează însă **la import**, deci aveau încă `.keyword`. **Pasul 5** reimportă regulile.

---

## 1. Ce s-a făcut

```powershell
Copy-Item .\data\rules.db .\data\rules_backup_before_lower.db     # copie de siguranță
python -m modules.database.import_rules .\rules\sigma native        # 70 s
```

```
imported: 2421 (correlation: 7, correlation skipped: 0) | atomic skipped: 5 | load errors: 0
{'total_rules': 2421, 'active_rules': 2400, 'inactive_rules': 21}
```

Importul păstrează starea fiecărei reguli (`preserve_enabled=True`): 2400 de reguli active, ca înainte.

**Revenirea la starea de dinainte** (doar dacă e nevoie):
```powershell
Copy-Item .\data\rules_backup_before_lower.db .\data\rules.db -Force
```

---

## 2. Câmpurile de grupare din `rules.db` (valori reale)

| Tip | Regula | Câmpuri de grupare |
|---|---|---|
| event_count | Multiple AppX Packages Blocked by AppLocker | `Hostname.lower` |
| event_count | Repeated Alternate PowerShell Host Invocations | `ComputerName.lower` |
| event_count | Repeated External Remote SMB Logons from Public IP | `TargetUserName.lower`, `Hostname.lower` |
| event_count | Repeated Process Access Detected | `SourceImage.lower`, `TargetImage.lower` |
| event_count | High Frequency Of Non-Existing / Ghosted Process Execution | `ComputerName.lower` |
| value_count | Bruteforce via password reset Count | `TargetSid.lower`; numără `host.lower` |
| event_count | Multiple failed logons for a single user | `TargetUserName.lower`, `TargetDomainName.lower` |

Corelații rămase pe `.keyword`: **0**.

---

## 3. Verificarea: motorul real pe `windows-events` (APT29)

Am folosit `run_window` cu regulile de corelație din `rules.db`, pe 3 ferestre de 120 s, cu un dicționar de cooldown comun. Alertele au rămas în memorie, nu au fost trimise la `hids-alerts`.

| Fereastra | Înainte (rularea din 8 decembrie, `.keyword`) | Acum (`.lower`) |
|---|---|---|
| 02:55:26 → 02:57:26 | 3 alerte: SMB (8), svchost→`System32\svchost` (1132), svchost→`system32\svchost` (98) | **2 alerte**: SMB (8), svchost→svchost (**1230**) |
| 02:57:26 → 02:59:26 | 5 alerte noi | 6 alerte noi, 2 suprimate de cooldown |
| 02:59:26 → 03:01:26 | `powershell.exe`→svchost împărțit în 2 alerte (96 și 56), după scrierea `PowerShell.exe`/`powershell.exe` și `System32`/`system32` | **o alertă: 152** (= 96 + 56) |

Valorile afișate sunt scrierea primului eveniment al grupului, de exemplu `C:\windows\system32\svchost.exe` → `C:\windows\System32\svchost.exe`. Cheia de cooldown e normalizată: în ferestrele 2 și 3, grupurile deja alertate au fost suprimate (2 și 8), indiferent de scriere.

---

## 4. Rezumatul celor 5 pași

| Pas | Ce s-a schimbat | Unde |
|---|---|---|
| 1 | Index template: subcâmp `.lower` (normalizer `lowercase`), limita de 10 000 de câmpuri | `opensearch.py`, `main.py` |
| 2 | Gruparea pe `.lower`, printr-o singură funcție (`grouping_field`) | `translator.py`, `correlation_plan.py`, `value_count.py` |
| 3 | Scrierea originală în alerte (`top_hits`), cheia de cooldown `event_count` normalizată | `temporal.py`, `value_count.py`, `main.py` |
| 4 | Migrarea pe loc a lui `windows-events` | `opensearch.py`, `migrate_events_index.py` |
| 5 | Reimportul regulilor | `data/rules.db` |

**Rămase de actualizat:** fișierele din `random_files/`:
- `validate_temporal.py`: modul offline (`MemorySearch`) și crearea indexului de validare cu templateul;
- `test_value_count_import.py`: linia 83 așteaptă `host.name.keyword`.

Comenzile de rulare ale aplicației sunt în [rulare_aplicatie.md](rulare_aplicatie.md).
