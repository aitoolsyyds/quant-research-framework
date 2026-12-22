"""Exercise the versioned CLI and a missing file in a private recovery fixture."""
from dataclasses import replace
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

import versioned_entry as entry

HERE = Path(__file__).resolve().parent


def write(path, data):
    with path.open("x") as out:
        json.dump(data, out, indent=2, ensure_ascii=False)
        out.write("\n")


def flags(options):
    return [a for key, value in options.items() for a in ("--" + key, value)]


def missing_fixture(options, storage):
    replay, code, originals = entry.core()
    product = entry.bind(entry.parser().parse_args(flags(options)), replay, originals)
    label = product.selected["label"]
    native = str(product.selected["native"])
    fixture = storage / "fixture/content"
    for part in (Path("SCOPE.json"), Path("READY.json"), Path(native) / "READY.json"):
        path = fixture / label / part
        path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(product.content / label / part, path)
    incomplete = replace(product, content=fixture)
    entry.isolate_reads(incomplete, replay)
    try:
        entry.invoke_product(incomplete, replay, code, originals)
    except FileNotFoundError as error:
        entry.need(error.filename == "coordinate_window.parquet", "WRONG_MISSING_MEMBER")
        print(json.dumps(dict(status="C140_VERSIONED_ARCHIVE_REFUSED", reason=str(error),
                              scope=label, intentionally_missing=error.filename), ensure_ascii=False))
        return 75
    raise ValueError("MISSING_FIXTURE_UNEXPECTEDLY_ACCEPTED")


def run(root, name, command, expected, marker=None):
    dest = root / name
    dest.mkdir()
    begin = time.monotonic()
    with (dest / "RESULT.json").open("xb") as out, (dest / "STDERR.log").open("xb") as err:
        proc = subprocess.Popen(command, stdout=out, stderr=err)
        write(dest / "LAUNCH.json", dict(pid=proc.pid, argv=command,
                                       entry_sha256=sha256((HERE / "versioned_entry.py").read_bytes()).hexdigest()))
        try:
            rc = proc.wait(timeout=145)
            source = "OWN_SUBPROCESS_WAIT"
        except subprocess.TimeoutExpired:
            proc.terminate()
            rc = proc.wait(timeout=10)
            source = "OWN_SUBPROCESS_TIMEOUT_THEN_WAIT"
    write(dest / "WAIT.json", dict(pid=proc.pid, actual_exit=rc, source=source, seconds=time.monotonic()-begin))
    raw = (dest / "RESULT.json").read_bytes()
    entry.need(raw, f"NO_CHILD_RESULT:{name}:{rc}:{dest / 'STDERR.log'}")
    result = json.loads(raw)
    entry.need(rc == expected, f"WRONG_EXIT:{name}:{rc}:{result}")
    if marker:
        entry.need(marker in result["reason"], f"WRONG_REFUSAL:{name}:{result}")
    else:
        entry.need(result["pid"] == proc.pid and result["official_credit"] == 0
                   and result["production_lock_opened"] is False, "ACTUAL_PRIVATE_CANDIDATE_READBACK")
    print(name, rc, flush=True)
    return result


def check(where, selection):
    where = where.resolve()
    entry.need(where.parent == HERE and where.name.startswith("verification-"), "PRIVATE_TEST_OUTPUT_REQUIRED")
    where.mkdir()
    args = json.loads((HERE / "EXAMPLES.json").read_bytes())
    cli = [sys.executable, "-B", str(HERE / "versioned_entry.py")]
    owner_a = args["2010-109505"]
    owner_b = args["2012-188076"]
    refusals = {
        "wrong_original_owner": (owner_a | {"scope": owner_b["scope"]}, "ARCHIVE_SCOPE_OWNER_MISMATCH"),
        "wrong_B_receipt": (owner_a | {"b-receipt": owner_b["b-receipt"]}, "ARCHIVE_B_RECEIPT_NOT_SEALED"),
        "wrong_B_basis": (owner_a | {"expected": owner_b["expected"]}, "ARCHIVE_SCOPE_OWNER_MISMATCH"),
        "wrong_release_sha": (owner_a | {"scope-release-sha256": "0" * 64}, "ARCHIVE_INPUT_PIN_DRIFT"),
        "wrong_frame_sha": (owner_a | {"archive-sha256": "0" * 64}, "ARCHIVE_FRAME_NOT_SEALED"),
        "opposite_bundle_recovery_root": (owner_a | {"restored-root": owner_b["restored-root"]},
                                          "ARCHIVE_RESTORED_ROOT_NOT_SEALED"),
    }
    for name, (options, marker) in refusals.items():
        run(where, name, cli + flags(options), 75, marker)
    run(where, "missing_archive_body", [sys.executable, "-B", str(Path(__file__).resolve()), "missing-fixture",
                                      str(where / "missing_archive_body"), "2010-109505"], 75, "coordinate_window.parquet")
    for label in selection:
        run(where, label, cli + flags(args[label]), 0)


if __name__ == "__main__":
    if sys.argv[1] == "missing-fixture":
        examples = json.loads((HERE / "EXAMPLES.json").read_bytes())
        dest = Path(sys.argv[2]).resolve()
        entry.need(dest.parent.parent == HERE and dest.parent.name.startswith("verification-")
                   and dest.name == "missing_archive_body", "PRIVATE_MISSING_FIXTURE_ONLY")
        raise SystemExit(missing_fixture(examples[sys.argv[3]], dest))
    check(Path(sys.argv[1]), sys.argv[2:])
