"""Exercise real imports, previous native receipts, and two private child processes."""
import fcntl
from importlib.util import spec_from_file_location, module_from_spec
import inspect
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

import run_pair as pair

A, HOME = pair.A,pair.HOME
WAVE11 = HOME.parent/"wave11"


def main():
    fixture = Path(tempfile.mkdtemp(prefix="isolated-runtime-test-",dir=HOME))
    pair.collector()
    import readback as collision

    history = A.read(HOME/"IMPORT_FORENSICS.json")
    assert A.pin(Path(collision.__file__).resolve()) == history["actual_selected_file"]
    staged = A.read(pair.STAGING)
    publish = pair.load_readback(staged["readback_module"])
    assert Path(inspect.getsourcefile(publish)).resolve() == pair.LOCAL_READBACK
    assert "lease_fd" in inspect.signature(publish).parameters
    assert sys.modules["readback"] is collision
    try:
        pair.load_readback(history["actual_selected_file"])
    except AssertionError as exc:
        assert "WAVE12_EXACT_READBACK_SOURCE_REQUIRED" in str(exc)
    else:
        raise AssertionError("the explicit loader accepted the observed same-name file")

    # Verify the genuine last production and checker receipts using the new pure reader.
    source = WAVE11/"run_pair.py"
    spec = spec_from_file_location("_wave11_original_fixture_source",source)
    previous = module_from_spec(spec)
    spec.loader.exec_module(previous)
    verifier = publish.__globals__["verify_completed"]
    native_readback = verifier(previous)
    assert native_readback["keys"] == 753462 and native_readback["prespecified_samples"] == 5832
    assert native_readback["prespecified_differences"] == 0 and len(native_readback["payload_pins"]) == 896
    prior_hash = A.pin(WAVE11/"VERIFICATION.json")
    prior_proof = A.read(A.checked(prior_hash))
    assert native_readback["native"] == prior_proof["native"]
    assert native_readback["payload_pins"] == prior_proof["payload_pins"]

    # Reuse the real subprocess launcher with inert children holding a private flock.
    test_lock=fixture/"private.lock"
    test_lock.touch()
    source=fixture/"probe.py"
    source.write_text(
        'import fcntl,json,os,sys\n'
        '_, mode, phase, fd, _ = sys.argv\n'
        'assert mode=="child"\n'
        'f= int(fd)\n'
        'fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)\n'
        'identity=os.fstat(f)\n'
        'print(json.dumps({"role":phase,"pid":os.getpid(),"inode":identity.st_ino}),flush=True)\n')
    pair.previous_launcher.cache_clear()
    phases = {}
    with patch.multiple(pair,RUN=fixture,CODE=source):
        launcher=pair.previous_launcher()
        with test_lock.open("rb") as locked:
            fcntl.flock(locked.fileno(),fcntl.LOCK_EX)
            for phase in ("compute","check"):
                assert launcher(phase,locked,"private-probe")==0
                out=A.read(fixture/f"{phase}.log")
                terminal=A.read(fixture/f"{phase}.exit.json")
                assert out["pid"]==terminal["pid"] and out["role"]==phase and out["inode"]==test_lock.stat().st_ino
                assert terminal["exit_code"]==0 and terminal["source"]=="OWN_SUBPROCESS_WAIT"
                phases[phase]=A.pin(fixture/f"{phase}.exit.json")
            refusal=subprocess.run([str(A.PYTHON),"-B","-c",
                "import fcntl,sys; fd=open(sys.argv[1],'rb'); "
                "fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)",str(test_lock)],capture_output=True,text=True)
            assert refusal.returncode != 0 and "BlockingIOError" in refusal.stderr
            st=test_lock.stat()
            A.save(fixture/"admission.json",{"lock_inode":st.st_ino,"lock_device":st.st_dev})
            local=SimpleNamespace(HEAVY=test_lock,read=A.read,save=A.save,pin=A.pin)
            runtime=SimpleNamespace(A=local,RUN=fixture,HOME=fixture)
            with patch.dict(publish.__globals__,{"verify_completed":lambda _r: {"status":"PRIVATE_FIXTURE_ONLY"}}):
                output=publish(runtime,lease_fd=locked.fileno())
                assert output["verification_published_under_shared_flock"] and output["shared_lock"]["inode"]==st.st_ino
                try:
                    publish(runtime,lease_fd=locked.fileno())
                except FileExistsError:
                    pass
                else:
                    raise AssertionError("the private writer overwrote a verification receipt")
                assert A.read(fixture/"VERIFICATION.json")==output
    pair.previous_launcher.cache_clear()
    assert len({A.read(A.checked(ref))["pid"] for ref in phases.values()})==2
    assert prior_hash==A.pin(WAVE11/"VERIFICATION.json") and not pair.RUN.exists()
    result={"status":"PASS_IMPORT_AND_LEASE_REGRESSION","at":A.now(),"readback_origin":A.pin(pair.LOCAL_READBACK),
            "observed_wrong_module":history["actual_selected_file"],"same_name_rejected":True,
            "genuine_prior_receipt":prior_hash,"genuine_prior_normal_verifier_count":len(native_readback["payload_pins"]),
            "private_test_only":str(fixture),"inert_native_waits":phases,"competing_private_lease_rejected":True,
            "exclusive_proof_publication_rechecked":True,"new_scope_production_started":False}
    A.save(HOME/"TEST_VERIFICATION.json",result)
    print(json.dumps(A.pin(HOME/"TEST_VERIFICATION.json"),ensure_ascii=False))


if __name__ == "__main__":
    main()
