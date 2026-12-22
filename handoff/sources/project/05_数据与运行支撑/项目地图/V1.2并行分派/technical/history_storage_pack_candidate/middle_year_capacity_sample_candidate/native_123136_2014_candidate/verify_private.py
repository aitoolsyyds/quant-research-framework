"""Load original real-mode runtime without market data, then check genuine supervised children privately."""
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp

sys.path.insert(0, str(Path(__file__).resolve().parent))
import controller as M

C = M.C
ROOT = Path(mkdtemp(prefix="private-123136-", dir=C.HERE))


def real_runtime():
    expected = C.expectation()
    owner = ROOT / "owner"
    authority = C.save(ROOT / "PRIVATE_FIXTURE_ONLY.json", {"synthetic": True, "effects": False})
    C.bind_owner(owner, expected, authority)
    checker = ROOT / "probe-runtime.py"
    checker.write_text(
        "import sys\n"
        f"sys.path.insert(0, {str(C.HERE)!r})\n"
        "import contract as C\n"
        "import json\n"
        "from pathlib import Path\n"
        "ex=C.expectation()\n"
        "paths,allowed=C.install_role_guard(Path(sys.argv[1]),ex,'check')\n"
        "a=C.original_adapter(Path(sys.argv[1]))\n"
        "annual,entry,book,base,req,spec,oracle,targets=a.basis(C.NATIVE)\n"
        "batch,codec,rt,frame=base.runtime(req)\n"
        "assert len(rt[5])==265 and targets=={C.NATIVE:ex['days']}\n"
        "assert req['parts']==ex['d74'] and req['output_cap']==64<<20\n"
        "assert not paths and not allowed\n"
        "before=False\n"
        "try:\n"
        "    Path(ex['d74'][0]['path']).open('rb')\n"
        "except ValueError as error:\n"
        "    before=str(error).startswith('BODY_OUTSIDE_EXACT_ROLE_ALLOWLIST:')\n"
        "assert before\n"
        "print(json.dumps({'definitions':len(rt[5]),'keys':req['component_keys'],'target':sorted(targets),"
        "'output_cap':req['output_cap'],'rejected_B_market_open':before,'actual_market_body_opens':len(paths)}))\n"
    )
    checked = subprocess.run([sys.executable, "-I", "-B", str(checker), str(owner)], cwd=C.PROJECT,
                             capture_output=True, text=True, timeout=35)
    (ROOT / "RUNTIME.stdout").write_text(checked.stdout)
    (ROOT / "RUNTIME.stderr").write_text(checked.stderr)
    C.need(checked.returncode == 0, "REAL_RUNTIME_PROBE_FAILED:" + checked.stderr[-3000:])
    return {"actual_exit": checked.returncode, "public_contract": json.loads(checked.stdout),
            "stdout": C.pin(ROOT / "RUNTIME.stdout"), "stderr": C.pin(ROOT / "RUNTIME.stderr")}


def child_contract(fail_at):
    owner = ROOT / f"supervisor-{fail_at}"
    owner.mkdir()
    fd = os.open(ROOT / "private.lock", os.O_CREAT | os.O_RDWR, 0o600)
    try:
        lease = os.fstat(fd)
        called, phase_results = [], {}

        def run(role, task):
            called.append((role, task))
            code = 3 if task.endswith(f"segment{fail_at:03d}") else 0
            child = ("import os,sys,time; i=os.fstat(int(sys.argv[1])); "
                     "assert (i.st_dev, i.st_ino)==tuple(map(int,sys.argv[2:4])); "
                     "time.sleep(0.18); sys.exit(int(sys.argv[4]))")
            argv = [sys.executable, "-I", "-B", "-c", child, str(fd), str(lease.st_dev), str(lease.st_ino), str(code)]
            receipt = M.supervised_phase(owner, role, task, argv, fd)
            if role == "compute":
                i = int(task[-3:])
                phase_results[task] = {"published": 3 if i == 6 else 12,
                                       "keys": min(i * 12, 63) * 1264, "complete": i == 6}
            return receipt

        try:
            phases, proof = M.execute_phases(run, phase_results.__getitem__, lambda: {"fixture_B": True})
        except AssertionError:
            C.need(fail_at == 2 and [role for role, _ in called] == ["compute", "compute"],
                   "A_FAILURE_MUST_NOT_START_B")
            actual = owner / "native" / called[-1][1] / "compute.exit.json"
            C.need(C.read(actual)["native_exit"] == 3 and not (owner / "native" / str(C.NATIVE)).exists(),
                   "FAILED_PHASE_RECEIPT_OR_B_SUPPRESSION_CHANGED")
            return {"actual_A_failure": C.pin(actual), "actual_exit": 3, "B_started": False}
        C.need(fail_at == 0 and proof == {"fixture_B": True} and len(phases) == 7, "SIX_A_THEN_ONE_B_REQUIRED")
        return {"actual_successful_phase_waits": phases, "B_started": True}
    finally:
        os.close(fd)


def main():
    print(json.dumps({"status": "PRIVATE_ORIGINAL_RUNTIME_AND_ACTUAL_RESOURCE_SUPERVISOR_CONTRACT",
                      "private_root": str(ROOT), "runtime": real_runtime(), "bad_A": child_contract(2),
                      "successful_sequence": child_contract(0), "actual_production_started": False,
                      "production_lock_opened": False, "formal_written": False}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
