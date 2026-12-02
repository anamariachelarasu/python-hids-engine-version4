from modules.database.rules_db import RulesDB

SLOW = [
    "Relevant Anti-Virus Signature Keywords In Application Log",
    "Mimikatz Use",
    "Mailbox Export to Exchange Webserver",
    "Certificate Request Export to Exchange Webserver",
    "ProxyLogon MSExchange OabVirtualDirectory",
    "HybridConnectionManager Service Running",
    "WMI Persistence",
    "Remove Exported Mailbox from Exchange Webserver",
    "Exchange Set OabVirtualDirectory ExternalUrl Property",
    "Potential Defense Evasion Activity Via Emoji Usage In CommandLine - 1",
    "Potential Defense Evasion Activity Via Emoji Usage In CommandLine - 2",
    "Potential Defense Evasion Activity Via Emoji Usage In CommandLine - 3",
    "Potential Defense Evasion Activity Via Emoji Usage In CommandLine - 4",
    "MSExchange Transport Agent Installation - Builtin",
    "PUA - PingCastle Execution",
    "Sysmon Configuration Modification",
    "Zerologon Exploitation Using Well-known Tools",
    "Malicious PowerShell Scripts - PoshModule",
    "Malicious PowerShell Commandlets - PoshModule",
    "Malicious PowerShell Commandlets - ScriptBlock",
    "Hacktool Execution - Imphash",
]

db = RulesDB()
for t in SLOW:
    print(f"{db.set_rule_status(title=t, schema='native', enabled=0)}  {t}")
print(db.get_stats("native"))