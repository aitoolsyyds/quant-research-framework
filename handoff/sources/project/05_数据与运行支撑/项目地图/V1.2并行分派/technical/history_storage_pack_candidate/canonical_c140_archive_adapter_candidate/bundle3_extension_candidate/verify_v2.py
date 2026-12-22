"""Exercise extension, predecessor compatibility and cross-seal rejection via the real CLI."""
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
import time

from versioned_entry_v2 import EXTENSION_SHA, HERE, V1, load_v1

EXPECTED = {
    "2010-122760": (7268, 8, None),
    "2025-641950": (79000, 8, "ALL_ROWS_NS2_ROLE_AND_OUTER_SEED_BINDING"),
    "predecessor_2024-641950": (37288, 12, "ALL_ROWS_NS2_ROLE_AND_OUTER_SEED_BINDING"),
}


def document(path):
    return json.loads(path.read_bytes())


def write(path, value):
    with path.open("x") as file:
        json.dump(value, file, ensure_ascii=False, indent=2)
        file.write("\n")


def run(root, case, script, options, reason=None):
    dest = root / case
    dest.mkdir()
    argv = [sys.executable, "-B", str(script)] + [
        word for key, value in options.items() for word in ("--" + key, value)
    ]
    began = time.monotonic()
    with (dest / "RESULT.json").open("xb") as out, (dest / "STDERR.log").open("xb") as err:
        child = subprocess.Popen(argv, stdout=out, stderr=err)
        write(dest / "LAUNCH.json", dict(pid=child.pid, argv=argv, code_sha256=sha256(script.read_bytes()).hexdigest()))
        try:
            code = child.wait(timeout=145)
            source = "OWN_SUBPROCESS_WAIT"
        except subprocess.TimeoutExpired:
            child.terminate()
            code = child.wait(timeout=10)
            source = "OWN_SUBPROCESS_TIMEOUT_THEN_WAIT"
    write(dest / "WAIT.json", dict(pid=child.pid, actual_exit=code, source=source, seconds=time.monotonic()-began))
    if (dest / "RESULT.json").stat().st_size == 0:
        raise ValueError(f"V2_CHILD_NO_RESULT:{case}:{code}")
    result = document(dest / "RESULT.json")
    print(case, code, flush=True)
    if reason is not None:
        if code != 75 or result["status"] != "C140_VERSIONED_ARCHIVE_REFUSED" or reason not in result["reason"]:
            raise ValueError(f"V2_INCORRECT_REFUSAL:{case}:{result}")
        return
    keys, samples, qa = EXPECTED[case]
    expected_seal = load_v1().COLD_SEAL_SHA if case.startswith("predecessor_") else EXTENSION_SHA
    if (code != 0 or result["version"] != 2 or result["pid"] != child.pid
            or result["trust_seal_sha256"] != expected_seal or result["namespace_qa"] != qa
            or result["checks"] != {
                "structure": dict(mode="full", checked=keys, expected=keys, differences=0),
                "numeric": dict(mode="prespecified_sample", checked=samples, expected=samples, differences=0)}
            or result["official_writes"] != 0 or result["official_credit"] != 0):
        raise ValueError(f"V2_DIVERGED_FROM_ORIGINAL_B:{case}:{result}")


def check(root):
    root = root.absolute()
    if root.parent != HERE or root.resolve() != root or not root.name.startswith("verification-"):
        raise ValueError("V2_EXACT_PRIVATE_VERIFICATION_DIRECTORY")
    root.mkdir()
    extension = document(HERE / "EXAMPLES.json")
    old = document(V1.parent / "EXAMPLES.json")["2024-641950"]
    latest = extension["2025-641950"]
    script = HERE / "versioned_entry_v2.py"
    negatives = {
        "bundle3_prior_B_of_same_native": (script, latest | {"b-receipt": old["b-receipt"]},
                                           "ARCHIVE_B_RECEIPT_NOT_SEALED_FOR_BUNDLE"),
        "bundle3_prior_owner_of_same_native": (script, latest | {"scope": old["scope"]},
                                               "ARCHIVE_SCOPE_OWNER_MISMATCH"),
        "bundle3_prior_recovery_root": (script, latest | {"restored-root": old["restored-root"]},
                                        "ARCHIVE_RESTORED_ROOT_NOT_SEALED_FOR_BUNDLE"),
        "bundle3_prior_frame": (script, latest | {"archive": old["archive"], "archive-sha256": old["archive-sha256"]},
                                 "ARCHIVE_FRAME_NOT_SEALED_FOR_BUNDLE"),
        "bundle1_extension_frame": (script, old | {"archive": latest["archive"],
                                                "archive-sha256": latest["archive-sha256"]},
                                     "ARCHIVE_FRAME_NOT_SEALED_FOR_BUNDLE"),
        "bundle3_wrong_frame_sha": (script, latest | {"archive-sha256": "0" * 64},
                                    "ARCHIVE_FRAME_NOT_SEALED_FOR_BUNDLE"),
        "v1_still_rejects_bundle3": (V1, latest, "ARCHIVE_NOT_COLD_RESTORED_AND_SEALED"),
    }
    for case, (runner, options, marker) in negatives.items():
        run(root, case, runner, options, marker)
    for case in extension:
        run(root, case, script, extension[case])
    run(root, "predecessor_2024-641950", script, old)


if __name__ == "__main__":
    check(Path(sys.argv[1]))
