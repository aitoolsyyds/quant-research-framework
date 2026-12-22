"""Freeze narrow adaptations of the already-run repaired day/month bundle."""
from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).resolve().parent
DONOR = HERE.with_name("daily_month_next_after_wave27_import_recovery_candidate")
M = HERE / "managed_pair_candidate"
A = HERE / "adoption_candidate"


def original(part, file):
    return (DONOR/part/file).read_text()


def write(dir, name, body):
    (dir/name).write_text(body)


def changes(text, values):
    for before,after in values:
        if before not in text:
            raise ValueError("Exact repaired source site changed: "+before)
        text = text.replace(before,after)
    return text


for name in ("borrow.py","month_adapter.py","preflight_candidate.py"):
    write(M,name,original("managed_pair_candidate",name))
common = [("other39-daily6.02.2024","other39-daily6.03.2024"),("month61.33.2018","month61.36.2018"),
          ("fiscal162.202008.202009","fiscal162.202010.202011"),('["202008", "202009"]','["202010", "202011"]'),
          ("fiscal/wave27_next_frozen_candidate","fiscal/wave28_next_frozen_candidate"),
          ("daily6_after_fiscal130_02_2024_run_001","daily6_after_cross032_03_2024_run_001"),
          ("69360","62856"),("24705","27999"),("1072","1497"),
          ("DAY02_MONTH33","DAY03_MONTH36"),("DAILY02_2024_AND_MONTH33_2018_AFTER_FISCAL130","DAILY03_2024_AND_MONTH36_2018_AFTER_FISCAL132"),
          ("FISCAL130","FISCAL132"),("fiscal130","fiscal132")]
for name in ("contract.py","controller.py","native.py","release.py"):
    text=original("managed_pair_candidate",name)
    for before,after in common + [("YEAR=2018, BUCKET=33","YEAR=2018, BUCKET=36")]:
        text = text.replace(before,after)
    if name=="contract.py":
        text=changes(text,[('"borrow.py", "prepare_pair.py", "preflight_candidate.py", "live_queue.py", "release.py"',
                            '"borrow.py", "prepare_pair.py", "preflight_candidate.py", "live_queue.py", "release.py", "scope_preview.py"')])
    write(M,name,text)

old=original("managed_pair_candidate","prepare_pair.py")
old=changes(old,[
    ('MONTHLY / "daily_month_next_after_wave27_preview/HANDOFF.json"','MONTHLY / "after_day905_month663_original_queue_readback/HANDOFF.json"'),
    ("7812cc74b380410a68c87d460b225321a4a016ee944040809cb73270e649657d","6ea253f3f642fd7815a3e69e82ee8735a616de451ac64e2da523fd82ef70faea"),
    ('== 199','== 200'),('69360','62856'),('1072','1497'),('24705','27999'),
    ('"fiscal130"','"fiscal132"'),("EXACT_DAY02_MONTH33","EXACT_DAY03_MONTH36"),
    ('WAVE27 = FHOME.parent / "managed.py"','WAVE27 = FHOME.parent / "managed.py"'),
])
st=old.index("def validate_preview():")
en=old.index("\n\ndef staged",st)
validate='''def validate_preview():
    from scope_preview import frozen
    scope = frozen()
    engine = pin(ENGINE)
    need(engine["sha256"] == ENGINE_SHA, "PINNED_ORIGINAL_JOINT_ENGINE_CHANGED")
    return {"shared_lock":scope["shared_lock"],"prior_formal":scope["prior_pair"],"plans":scope["plans"]},engine
'''
old=old[:st]+validate+old[en:]
write(M,"prepare_pair.py",old)

for name in ("proof.py","adopt.py","transaction.py"):
    text=original("adoption_candidate",name)
    for before,after in common + [
       ("[904, 53960706]","[905, 54030066]"),("[662, 19069210]","[663, 19093915]"),
       ("AFTER = {DAY_AXIS: [905, 54030066], MONTH_AXIS: [663, 19093915]}",
        "AFTER = {DAY_AXIS: [906, 54092922], MONTH_AXIS: [664, 19121914]}"),
       ("94065","90855"),("DAILY_BUCKET_02","DAILY_BUCKET_03"),
       ("EXACT_PREVIOUS_ACTUAL_PAIR_AND_904_662","EXACT_PREVIOUS_ACTUAL_PAIR_AND_905_663"),
       ("POST_REAL_DAILY02_2024_MONTH33_2018_AFTER_FISCAL132_AND_CROSS016_024",
        "POST_REAL_DAILY03_2024_MONTH36_2018_AFTER_FISCAL132_AND_CROSS032_040"),
       ("daily_month_next_after_wave27_preview/HANDOFF.json","after_day905_month663_original_queue_readback/HANDOFF.json"),
       ("7812cc74b380410a68c87d460b225321a4a016ee944040809cb73270e649657d","6ea253f3f642fd7815a3e69e82ee8735a616de451ac64e2da523fd82ef70faea"),
    ]:
        text=text.replace(before,after)
    if name=="proof.py":
        st=text.index("def actual_historical_fiscal(")
        en=text.index("\n\ndef actual(",st)
        text=text[:st]+'''def actual_historical_fiscal(lock, formal):
    live = F.custody(historical=True)
    need(live["shared_lock"]==lock and live["fiscal"]["final"]==formal,"EXACT_FISCAL132_AND_CROSS032_040_HISTORICAL_CHAIN")
    sealed = F.fiscal_gate(lock,formal,sealed=True)
    need(F.handoff(live)==sealed,"EXACT_DAY03_MONTH36_SEALED_FORMAL_CUSTODY_CHANGED")
    return sealed
'''+text[en:]
        text=changes(text,[
            ('staged["daily"]["scope"] == DAY\n         and staged["monthly"]["scope"] == MONTH',
             'staged["pair"] == PAIR'),
            ('staged["plans"]["monthly"]','staged["actual_preflights"]["monthly"]'),
            ('sealed["plans"]["daily"]','sealed["actual_preflights"]["daily"]'),
            ('sealed["plans"]["monthly"]','sealed["actual_preflights"]["monthly"]')])
    if name=="adopt.py":
        st=text.index("def post_identity(")
        en=text.index("\n\ndef post_child(",st)
        text=text[:st]+'''def original_post_identity(pid):
    installed = contract()[0]["installed"]
    _, process_identity, _ = runtime(installed)
    return process_identity(pid)


def post_identity(pid):
    # Both parent and final-readback may have already loaded the protected runtime.
    # Ask the original identity reader once in a fresh interpreter.
    worker = HERE / "native_identity_readonly.py"
    need(T.sha256(worker.read_bytes()).hexdigest() == "__IDENTITY_SHA__", "EXACT_CLEAN_IDENTITY_SOURCE_DRIFT")
    command = [sys.executable, "-I", "-B", str(worker), str(pid)]
    child = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=20, check=False)
    need(child.returncode == 0 and not child.stderr, "CLEAN_ORIGINAL_IDENTITY_PROCESS_FAILED")
    result = json.loads(child.stdout)
    need(result["requested_pid"] == pid, "EXACT_CLEAN_IDENTITY_PROCESS_SCOPE")
    return None if result["identity"] is None else tuple(result["identity"])
'''+text[en:]
    if name=="adopt.py":
        identity_sha=sha256((A/"native_identity_readonly.py").read_bytes()).hexdigest()
        text=text.replace("__IDENTITY_SHA__",identity_sha)
    write(A,name,text)
