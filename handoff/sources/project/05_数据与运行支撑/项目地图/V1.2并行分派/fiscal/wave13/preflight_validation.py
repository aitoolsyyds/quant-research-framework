"""Verify the new wave using the exact frozen metadata and the existing B loader."""
from collections import Counter
import gzip
from hashlib import sha256
import inspect
import json
import os
from pathlib import Path
import subprocess
import sys

import run_pair as r
import wave13_admission as order

A = r.A
NEXT = order.WAVE12/"observer/NEXT_CANDIDATE.json"
PRIOR_STAGE = order.WAVE12/"STAGING.json"


def filesystem_audit(next_meta):
    body = {Path(item["path"]) for item in next_meta["prepared_manifest_metadata"]}
    allowed = {Path(item["expected_rows"]["path"]) for item in next_meta["expected_rows"].values()}
    axis = Path(A.read(PRIOR_STAGE)["metadata_inputs"]["axis"]["path"])
    allowed.add(axis)
    tracked = Counter()
    flags = os.O_CREAT | os.O_RDWR | os.O_WRONLY | os.O_APPEND | os.O_TRUNC

    def audit(event, args):
        assert event != "fcntl.flock", "PREFLIGHT_MUST_NOT_TAKE_LOCK"
        if event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        assert path != A.HEAVY and path not in body
        if args[2] & flags:
            assert path.is_relative_to(r.HOME)
        if path.is_relative_to(A.FACTOR) and path.suffix in {".parquet", ".gz", ".npz", ".npy", ".zip", ".csv"}:
            assert path in allowed, path
            tracked[str(path)] += 1
    sys.addaudithook(audit)
    return tracked


def frozen_sample(month, stage):
    chosen = stage["expected"][month]
    readiness = A.read(A.checked(chosen["ready"]))["months"][month]
    ref = chosen["expected_rows"]
    assert readiness["expected_rows"] == ref
    with gzip.open(A.checked(ref), "rt", encoding="utf-8") as fh:
        rows = [json.loads(line) for line in fh]
    keys = [(row["security_id"], row["source_id"], row["period_id"], row["component_id"]) for row in rows]
    assert len(keys) == len(set(keys)) == readiness["keys"] == 2916
    axes = {field: set(row[field] for row in rows) for field in ("security_id", "source_id","signal_available_at")}
    assert (len(axes["security_id"]), len(axes["source_id"])) == (18,162)
    assert axes["signal_available_at"] == {stage["calendar"][month]["decision_at"]}
    assert all(key[2:] == (month,"raw_exact") for key in keys)
    ordered = sorted(keys)
    key_hash = sha256(json.dumps(ordered,separators=(",",":")).encode()).hexdigest()
    tab_hash = sha256("".join("\t".join(key)+"\n" for key in ordered).encode()).hexdigest()
    assert key_hash == chosen["frozen_key_sha256"] == readiness["expected_key_sha256"]
    assert tab_hash == readiness["c110_tab_key_sha256"]
    return {"fixed_keys":len(keys),"expected_rows":ref,"format_hash":key_hash,"second_encoding_hash":tab_hash,
            "signal_available_at":next(iter(axes["signal_available_at"]))}


def scoped_processes():
    current = r.resources()
    tech = A.read(r.HOME/"TECH_ACTIVE.json")
    phases = []
    for p in sorted(order.TECH_OWNER.glob("native/*/*.launch.json")):
        native = A.read(p)
        if native["pid"] not in current["open_descriptor_pids"]:
            continue
        identity = A.process_identity(native["pid"])
        assert identity == tuple(native["identity"])
        assert native["shared_lock"] == current["shared_lock"]["path"] and native["lock_fd_inherited"]
        ps = subprocess.check_output(["/bin/ps","-ww","-p",str(native["pid"]),"-o","ppid=,command="],
                                     text=True,timeout=6).strip()
        assert ps.split()[0] == str(tech["supervisor_pid"])
        assert Path(native["argv"][3]) in (order.TECH_OWNER/"recover.py",
            order.TECH.parent/"wave3/check_wave3.py",order.TECH/"check_wave3.py")
        phases.append({"pid":native["pid"],"launch":A.pin(p),"ps":ps})
    current["matching_technical_native_launches"] = phases
    current["technical_supervisor_identity_matches"] = (
        A.process_identity(tech["supervisor_pid"]) == tuple(tech["acquisition"]["identity"]))
    return current


def main():
    next_meta = A.read(NEXT)
    assert next_meta["target"] == r.SCOPE
    tracked = filesystem_audit(next_meta)
    stage_pin = A.pin(r.STAGING)
    staged, fresh = r.admitted(stage_pin["sha256"])
    assert staged["prepared_manifest"] == next_meta["prepared_manifest_metadata"]
    expected_policy, policy, _, controls = r.frozen_controls()
    assert expected_policy == next_meta["policy"] == staged["policy"]
    stage_axes = staged["calendar"]
    assert stage_axes == next_meta["months"]
    assert sum(v["keys"] for v in stage_axes.values()) == 757026
    samples = {p:frozen_sample(p,staged) for p in r.PERIODS}

    checker = r.frozen.check_fiscal
    assert Path(checker.__file__).resolve() == A.checked(staged["independent_adapter"])
    kernel, decoder, schema, units = checker.comparator(policy)
    assert Path(kernel.co_filename) == A.checked(staged["comparator"])
    assert len(units) == 162 and decoder.__name__ == "Partition"
    native_reader = Path(inspect.getsourcefile(decoder)).resolve()
    controls_policy = policy["adapter_controls"]
    reader_manifest = A.read(A.checked(controls_policy["fiscal_reader_manifest"]))
    assert native_reader == A.checked(reader_manifest["members"]["adapter.py"])
    assert schema == A.read(A.checked(controls_policy["fiscal_codec"]))
    load_final = r.load_readback(staged["readback_module"])
    assert Path(load_final.__code__.co_filename).resolve() == r.LOCAL_READBACK
    assert callable(r.previous_launcher())

    task = order.previous_acceptance().T.lc.load()[0]["base"]["nodes"][r.SCOPE]["task"]
    argv = [*task["command"][:4], "preflight", *task["command"][5:8]]
    actual = subprocess.run(argv, cwd=task["cwd"], capture_output=True, timeout=30)
    for filename, content in (("original_preflight.stdout",actual.stdout),("original_preflight.stderr",actual.stderr)):
        with (r.HOME/filename).open("xb") as f:
            f.write(content)
    receipt = {"argv":argv,"cwd":task["cwd"],"exit_code":actual.returncode,
               "stdout":A.pin(r.HOME/"original_preflight.stdout"),"stderr":A.pin(r.HOME/"original_preflight.stderr")}
    A.save(r.HOME/"ORIGINAL_NATIVE_PREFLIGHT.json",receipt)
    assert actual.returncode == 0
    native = json.loads(actual.stdout)
    assert native == A.read(A.checked(staged["native_preflight"]))
    assert native["ready"] == controls["independent_ready"] and native["numeric_body_opens"] == 0 and native["effects"] is False
    fresh_resource = scoped_processes()
    caps = staged["caps"]
    assert fresh_resource["available_memory_bytes"] >= caps["rss_bytes"]
    assert fresh_resource["available_disk_bytes"] >= caps["disk_reserve_bytes"]+caps["output_bytes"]
    assert not r.RUN.exists() and not (r.HOME/"CONTROLLER_ORDER.json").exists()
    evidence = {"status":"PASS_ORIGINAL_NATIVE_PREFLIGHT_AND_INDEPENDENT_PATH",
                "at":A.now(),"scope":r.SCOPE,"staged":stage_pin,"source_previous_candidate":A.pin(NEXT),
                "resource":fresh_resource,"original_exit":receipt,"formal_base":fresh,"frozen_calendar":stage_axes,
                "exact_sample_axes":samples,"frozen_B_reader":A.pin(native_reader),"frozen_B_comparator":staged["comparator"],
                "exact_prepared_file_count":len(staged["prepared_manifest"]),
                "exact_prepared_manifest_sha256":A.digest(staged["prepared_manifest"]),
                "prepared_manifest_hashes_match_previous_plan":True,"prepared_single_pass_bytes":350760923,
                "observed_allowed_axis_and_sample_body_opens":dict(tracked),"prepared_bodies_opened":0,
                "raw_market_financial_bodies_opened":0,"numeric_comparison_run":False,"lock_ever_opened":False,
                "production_started":False,"formal_written":False}
    A.save(r.HOME/"PREFLIGHT_VERIFICATION.json",evidence)
    print(json.dumps({k:evidence[k] for k in ("status","scope","frozen_calendar","exact_prepared_manifest_sha256","resource")},
                     ensure_ascii=False))


if __name__ == "__main__":
    main()
