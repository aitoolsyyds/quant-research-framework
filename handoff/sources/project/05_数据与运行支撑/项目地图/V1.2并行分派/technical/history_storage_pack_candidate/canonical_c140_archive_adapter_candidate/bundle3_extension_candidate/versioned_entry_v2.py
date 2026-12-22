"""Add one actual bundle-3 cold-recovery seal to the V1 read-only entry."""
from contextlib import redirect_stdout
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import sys
from types import ModuleType

HERE = Path(__file__).resolve().parent
V1 = HERE.parent / "versioned_entry_candidate/versioned_entry.py"
V1_SHA = "bfd2f150de2929d35f3854b40f5c102e0c9fea49746df4a45e7c510620a79e13"
V1_CONTROLLER = V1.parent / "controller_verification_001/CONTROLLER_VERSION_V1_ACCEPTANCE.json"
V1_CONTROLLER_SHA = "eeb611e82cf548a5cd6200764da1a55009f2b94bca545317a81c2e7bef90610d"
EXTENSION_SHA = "44514bcdbf64e97f42ac58ca4c8eb77eff15234fef0a2e166a663ed7a6aa9baf"
EXTENSION_CODE_SHA = "862e92d74bb9f366fe597c09f9050fb8b29910e3cc75fb432401bb542cbf7a32"


def load_v1():
    raw = V1.read_bytes()
    if sha256(raw).hexdigest() != V1_SHA or V1.resolve() != V1:
        raise ValueError("BUNDLE3_VERSION_V1_SOURCE_DRIFT")
    v1 = ModuleType("_sealed_version_v1")
    v1.__file__ = str(V1)
    sys.modules[v1.__name__] = v1
    exec(compile(raw, str(V1), "exec"), vars(v1))
    return v1


def main():
    v1 = load_v1()
    args = v1.parser().parse_args()
    seal_sha = v1.COLD_SEAL_SHA
    if args.bundle == "bundle-3":
        extension = json.loads(v1.read(HERE / "FINAL_READBACK.json", EXTENSION_SHA))
        controller = extension["parent_v1_controller_acceptance"]
        prior = extension["prior_cold_seal"]
        v1.need(extension["extension_for"] == "bundle-3"
                and [row["bundle"] for row in extension["bundles"]] == ["bundle-3"]
                and prior["sha256"] == seal_sha
                and controller["sha256"] == V1_CONTROLLER_SHA and controller["path"] == str(V1_CONTROLLER),
                "BUNDLE3_PREDECESSOR_SEAL_OR_OWNER_DRIFT")
        v1.read(V1_CONTROLLER, controller)
        original_core = v1.core

        def extension_core():
            replay, candidate, originals = original_core()
            v1.need(Path(prior["path"]) == replay.COLD / "FINAL_READBACK.json", "BUNDLE3_PREDECESSOR_PATH")
            v1.read(Path(prior["path"]), prior)
            replay.COLD = HERE
            return replay, candidate, originals

        v1.core = extension_core
        v1.COLD_SEAL_SHA = seal_sha = EXTENSION_SHA
        v1.COLD_CODE_SHA = EXTENSION_CODE_SHA

    output = StringIO()
    with redirect_stdout(output):
        v1.main(args)
    result = json.loads(output.getvalue())
    result.update(version=2, checker_version=1, bundle=args.bundle, trust_seal_sha256=seal_sha)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, OSError) as error:
        print(json.dumps(dict(status="C140_VERSIONED_ARCHIVE_REFUSED", reason=str(error)),
                         ensure_ascii=False), flush=True)
        raise SystemExit(75)
