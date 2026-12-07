#the test of the test: does the validation dataset (validate_temporal.py) catch mistakes in temporal.py and main.py?
#
#theory (mutation testing): a validation that never fails proves nothing; it could be too weak to see a mistake.
#so we make the mistakes ourselves. a "mutation" is one small, typical bug (a < that became <=, a forgotten offset,
#a sum instead of a max ...). for each mutation, the file is copied IN MEMORY, the bug is written into the copy,
#and the whole validation (hand-written checks + sweep + scheduler) runs on the copy, offline.
#  - the validation fails      -> the mutation is "caught": the dataset can see this kind of bug
#  - the validation still passes -> the dataset is blind to it: a scenario is missing (or the mutation changes nothing
#                                 that can be observed)
#the files modules/parser/temporal.py and modules/parser/main.py on disk are never changed.
#
#usage (from the project folder):  python modules/parser/validate_temporal_mutations.py
#the exit code is 0 when the unchanged code passes and every mutation is caught

import contextlib
import io
import json
import sys
import types
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from modules.parser import main as engine
from modules.parser import temporal
from modules.parser import validate_temporal as validation

#(name, file, text of the file, text that replaces it). each text must appear exactly once in its file
MUTATIONS = [
    #temporal.py (stages 3 and 4)
    ("M1 window end included (lt -> lte)", "temporal.py",
     '{"gte": to_iso(start), "lt": to_iso(end)}',
     '{"gte": to_iso(start), "lte": to_iso(end)}'),
    ("M2 child tick at E - L included", "temporal.py",
     "if owner_tick - owner_window < child_tick and child_tick <= owner_tick:",
     "if owner_tick - owner_window <= child_tick and child_tick <= owner_tick:"),
    ("M3 child tick at E excluded", "temporal.py",
     "if owner_tick - owner_window < child_tick and child_tick <= owner_tick:",
     "if owner_tick - owner_window < child_tick and child_tick < owner_tick:"),
    ("M4 keys not normalized (case kept)", "temporal.py",
     "parts.append(normalize(value))",
     "parts.append(str(value))"),
    ("M5 histogram without offset", "temporal.py",
     "offset_ms = epoch_ms(end) % granularity_ms",
     "offset_ms = 0"),
    ("M6 histogram granularity = lookback, not gcd", "temporal.py",
     "return math.gcd(step_seconds, lookback_seconds)",
     "return lookback_seconds"),
    ("M7 lookback ignores the scheduler step", "temporal.py",
     "if plan_seconds > step_seconds:",
     "if True:"),
    ("M8 sum of counts instead of the strongest", "temporal.py",
     '    if info["count"] > current["count"]:\n        current["count"] = info["count"]',
     '    current["count"] = current["count"] + info["count"]'),
    ("M9 one child tick too few", "temporal.py",
     "child_tick_number = tick_count(child_span, step_seconds)",
     "child_tick_number = tick_count(child_span - step_seconds, step_seconds)"),

    #main.py (stage 5): only check 3 runs main.py, so only check 3 can catch these
    ("M10 temporal rules treated as skipped", "main.py",
     "temporal_rules.append(rule)",
     "skipped_rules.append(rule)"),
    ("M11 skip reason printed at every window", "main.py",
     "REPORTED_SKIPS.add((identity, reason))",
     "pass"),
    ("M12 cooldown key not normalized", "main.py",
     "group_items.append((name, normalize(alert.group_key[name])))",
     "group_items.append((name, str(alert.group_key[name])))"),
    ("M13 no cooldown for temporal rules", "main.py",
     "lookback = lookback_seconds_of(rule.correlation_plan, window)",
     "lookback = 0"),
    ("M14 one cooldown shared by all rules", "main.py",
     "return (rule_identifier, tuple(group_items))",
     'return ("", tuple(group_items))'),
]


#python source text -> a new module object (the file on disk is not used)
def module_from_source(source: str, module_name: str):
    module = types.ModuleType(module_name)
    code = compile(source, module_name, "exec")
    exec(code, module.__dict__)
    return module


#a copy of a source file, with "old" replaced by "new", loaded as a module
def mutated_module(source: str, file_name: str, old: str, new: str):
    if source.count(old) != 1:
        raise SystemExit("the mutation text is found " + str(source.count(old)) + " times in " + file_name + ": " + old)
    return module_from_source(source.replace(old, new), file_name.replace(".py", "") + "_mutant")


#a copy of the UNCHANGED main.py that calls the given (mutated) temporal module. main.py imported evaluate_temporal
#and lookback_seconds_of by name ("from modules.parser.temporal import ..."), so the copy gets the two functions of
#the mutant instead. this way check 3 also runs on the temporal.py mutations
def engine_calling(temporal_module, main_source: str):
    module = module_from_source(main_source, "main_calling_mutant")
    module.evaluate_temporal = temporal_module.evaluate_temporal
    module.lookback_seconds_of = temporal_module.lookback_seconds_of
    return module


#runs the whole validation (offline) with the given modules in the place of temporal.py and main.py.
#returns (failed hand-written checks, ids of those checks, sweep differences, scheduler problems)
def validate_with(temporal_module, engine_module, db_path, rules, events, expected):
    validation.temporal = temporal_module
    validation.engine = engine_module
    printed = io.StringIO()
    try:
        with contextlib.redirect_stdout(printed):
            passed, failed = validation.run_checks(validation.MemorySearch(events), "memory", rules, expected)
            evaluations, differences = validation.run_sweep(validation.MemorySearch(events), "memory", rules, expected, events)
            connector = validation.OfflineConnector(validation.MemorySearch(events))
            alerts, problems = validation.run_scheduler(connector, "memory", db_path, rules, expected, events)
    finally:
        validation.temporal = temporal
        validation.engine = engine

    failed_ids = []
    for line in printed.getvalue().splitlines():
        #"FAIL S13-a  bf_then_privileged ..." (a sweep / scheduler line starts with "FAIL   " and has no id)
        if line.startswith("FAIL ") and not line.startswith("FAIL   "):
            failed_ids.append(line.split()[1])
    return failed, failed_ids, differences, problems


def main() -> int:
    expected = json.loads((validation.DATASET_DIR / "expected.json").read_text(encoding="utf-8"))
    with contextlib.redirect_stdout(io.StringIO()):
        db_path = validation.import_dataset()
        rules = validation.load_rules(expected, db_path)
    events = validation.load_events()
    sources = {
        "temporal.py": Path(temporal.__file__).read_text(encoding="utf-8"),
        "main.py": Path(engine.__file__).read_text(encoding="utf-8"),
    }

    #first the unchanged code: it must pass, otherwise the results below mean nothing
    failed, failed_ids, differences, problems = validate_with(temporal, engine, db_path, rules, events, expected)
    if failed > 0 or differences > 0 or problems > 0:
        print("the unchanged code does not pass the validation: run validate_temporal.py first")
        return 1
    print("unchanged temporal.py and main.py: pass (" + str(len(expected["checks"])) + " checks, 0 sweep differences, "
          + "0 scheduler problems)\n")

    not_caught = 0
    for name, file_name, old, new in MUTATIONS:
        module = mutated_module(sources[file_name], file_name, old, new)
        if file_name == "temporal.py":
            temporal_module = module
            engine_module = engine_calling(module, sources["main.py"])
        else:
            temporal_module = temporal
            engine_module = module
        failed, failed_ids, differences, problems = validate_with(temporal_module, engine_module, db_path, rules, events, expected)
        if failed > 0 or differences > 0 or problems > 0:
            verdict = "CAUGHT"
        else:
            verdict = "NOT CAUGHT"
            not_caught += 1
        print(name.ljust(46) + " failed checks " + str(failed).rjust(2) + ", sweep differences "
              + str(differences).rjust(4) + ", scheduler problems " + str(problems).rjust(3) + "  -> " + verdict)
        if len(failed_ids) > 0:
            print("      checks that failed: " + " ".join(failed_ids))

    print()
    if not_caught == 0:
        print("OK: every mutation was caught")
        return 0
    print(str(not_caught) + " mutation(s) not caught: the dataset needs a scenario for them")
    return 1


if __name__ == "__main__":
    sys.exit(main())
