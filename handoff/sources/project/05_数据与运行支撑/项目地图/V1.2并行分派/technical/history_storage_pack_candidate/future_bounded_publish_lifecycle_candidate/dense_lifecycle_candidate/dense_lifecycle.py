"""Bind the unchanged private C140 lifecycle to the sealed dense 2025 NS2 security-year."""

import ast
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from types import ModuleType

HERE = Path(__file__).resolve().parent
BASE = HERE.parent / "lifecycle.py"
BASE_SHA = "6734aeb32d064d70ad11260b0f6f9aa36290157c158c01799652ab23db5664bd"
RAW = BASE.read_bytes()
if sha256(RAW).hexdigest() != BASE_SHA or BASE.resolve() != BASE:
    raise ValueError("SEALED_SPARSE_LIFECYCLE_CHANGED")
base = ModuleType("_sealed_dense_c140_lifecycle")
base.__file__ = str(Path(__file__).resolve())
sys.modules[base.__name__] = base
exec(compile(RAW, str(BASE), "exec"), vars(base))
base.PACK = HERE.parents[1]
base.ADAPTER = base.PACK / "canonical_c140_archive_adapter_candidate"
base.V2 = base.ADAPTER / "bundle3_extension_candidate"
base.LABEL, base.NATIVE, base.YEAR = "2025-641950", 641950, "2025"
base.KEYS, base.SAMPLES, base.BLOCKS, base.MEMBERS = 79_000, 8, 63, 508
base.B_SHA = "195d19d2eb150c3ed3d97ff286faa574247ea1e3d35afd352ba787d431a386b0"
base.PROFILE = "NS2_FIXED_SNAPSHOT_FIRST_CONFIRMED_COMMON_PHYSICAL_ROW_V1_CANDIDATE"
base.QA = "ALL_ROWS_NS2_ROLE_AND_OUTER_SEED_BINDING"
base.RELEASE_SHA = "9c7851754c487b4013338307689b790dc69cf0587d6a82699dc70eb930ae7967"
base.REQUEST_SHA = "33e6895a14df915e5c8e1dbdaea08547c761cbd77ce723f34d7321011dedbf41"
base.MANIFEST_SHA = "b3e41a8e636df581273f99683f8c69fcf95e6821496d7255075f7d0869880f60"
base.ROLE_SHA = "b7fe9718043a50b36aeae0259fece92300f3bfb9f529c1122afae7653e85ad0c"
base.ROLE_AUDIT_SHA = "da4d6418937dea2308ecbf3ed41f7e03bcf0af96355bc89a2cbf51d367e80c08"


def dense_ns2(scope_release, previous, bound_request):
    base.need(scope_release["namespace"] == "ns2" and previous["native"] == base.NATIVE
              and previous["namespace_qa"] == base.QA, "EXACT_DENSE_NS2_SCOPE_AND_ORIGINAL_B_REQUIRED")
    pins = {p["path"]: p for p in scope_release["pins"]}
    owner = Path(previous["ready"]["path"]).parents[2]
    original = pins[str(owner / "requests" / f"{base.NATIVE}.json")]
    manifest = pins[str(owner / "manifests" / f"{base.NATIVE}.json")]
    request, data = base.exact(original), base.exact(manifest)
    base.need(original["sha256"] == base.REQUEST_SHA and manifest["sha256"] == base.MANIFEST_SHA
              and request["ns2_input_manifest"] == manifest and data["native"] == request["ns2_native"] == base.NATIVE
              and request["year"] == base.YEAR and request["bucket"] == 30
              and data["profile"] == request["ns2_input_profile"] == base.PROFILE
              and request["input_manifest_sha256"] == bound_request["input_manifest_sha256"] == manifest["sha256"]
              and data["target_sha256"] == request["target_sha256"] == bound_request["target_sha256"]
              and data["source_role_audit_sha256"] == base.ROLE_AUDIT_SHA
              and data["source_role_input"] == request["source_role_input"]
              and data["source_role_input"]["sha256"] == base.ROLE_SHA,
              "EXACT_DENSE_NS2_REQUEST_ROLE_SCOPE_OR_INPUT_SHA_REQUIRED")
    acceptance = base.exact(data["source_role_input"])
    base.need(isinstance(acceptance, dict) and acceptance.get("scope") is not False, "DENSE_SOURCE_ROLE_ACCEPTANCE_INVALID")
    return data, pins


def remap(function, pairs):
    ast_source = ast.parse(RAW)
    node, = [part for part in ast_source.body if isinstance(part, ast.FunctionDef) and part.name == function]
    text = ast.get_source_segment(RAW.decode(), node)
    for old, new in pairs:
        base.need(text.count(old) == 1, "SEALED_LIFECYCLE_REBIND_SITE_CHANGED:" + function + ":" + old)
        text = text.replace(old, new)
    exec(compile(text, str(BASE) + ":dense-binding", "exec"), vars(base))


base.dense_ns2 = dense_ns2
remap("source_product", (
    ('a, = a_b["records_A"]\n    b = a_b["record_B"]\n    attest_phase(a, "compute")',
     '''a_pieces = a_b["records_A"]
    b = a_b["record_B"]
    need(len(a_pieces) == 6 and [a["keys"] for a in a_pieces] == [14536, 29704, 44872, 60040, 75208, 79000]
         and [a["complete"] for a in a_pieces] == [False, False, False, False, False, True],
         "DENSE_ORIGINAL_SEGMENT_CHAIN_CHANGED")
    for original in a_pieces:
        attest_phase(original, "compute")
    a = a_pieces[-1]'''),
    ('and check == product.previous and product.ns2_row_context is None, "REAL_COMPLETE_SAMPLE_A_B_REQUIRED")',
     '''and check == product.previous and product.ns2_row_context is not None
         and product.previous.get("namespace_qa") == QA and product.scope_release["sha256"] == RELEASE_SHA,
         "REAL_COMPLETE_DENSE_NS2_A_B_REQUIRED")
    observed_context = dense_ns2(exact(product.scope_release), product.previous, product.request)
    need(observed_context == product.ns2_row_context, "ORIGINAL_DENSE_NS2_CONTEXT_DIFFERS")'''),
    ('"scope_release": product.scope_release, "original_A_B": a_b, "archive_seals": archives,',
     '"scope_release": product.scope_release, "original_A_B": a_b, "archive_seals": archives,\n              "ns2_profile": PROFILE, "ns2_qa": QA,'),
    ('pin(V2 / "verification-001/2010-122760/RESULT.json",\n                                      checked(V2 / "verification-001/2010-122760/RESULT.json",',
     'pin(V2 / "verification-001/2025-641950/RESULT.json",\n                                      checked(V2 / "verification-001/2025-641950/RESULT.json",'),
    ("7770ed1e80bc4c9374ee6842f442130cef92408e33f6c13d764477b7a16d8e12",
     "26e1e11cc96f5df3cec4c8edf0ca6a03e22202c12f995dad403141d3e3873892"),
))
remap("native_check", (
    ('and oracle["prespecified"] == inputs["spec"] and scope_release["effects"] is False,',
     'and oracle["prespecified"] == inputs["spec"] and scope_release["effects"] is False\n'
     '         and inputs["ns2_profile"] == PROFILE and inputs["ns2_qa"] == QA and inputs["scope_release"]["sha256"] == RELEASE_SHA,'),
    ('    product = v1.Product', '    context = dense_ns2(scope_release, previous, inputs["request"])\n    product = v1.Product'),
    ('{int(key): days for key, days in inputs["targets"].items()}, None)',
     '{int(key): days for key, days in inputs["targets"].items()}, context)'),
    ('"checks": result, "input_sha256": inputs_sha, "manifest_sha256": manifest_sha,',
     '"checks": result, "namespace_qa": QA, "ns2_profile": PROFILE, "ns2_manifest_sha256": MANIFEST_SHA,\n'
     '            "ns2_role_audit_sha256": ROLE_AUDIT_SHA, "input_sha256": inputs_sha, "manifest_sha256": manifest_sha,'),
))
# Negative scope uses the other actual bundle-3 manifest, never the dense scope itself.
remap("cold_read", ((r'row["label"] == "2025-641950"', r'row["label"] == "2010-122760"'),))

measure_add = base.Measure.add


def observed(self, stage):
    at = datetime.now(timezone.utc).isoformat()
    measured = base.allocation(self.root)
    base.need(measured["allocated_bytes"] <= base.BUDGET,
              f"PRIVATE_FILESYSTEM_BUDGET_EXCEEDED:{stage}:{measured['allocated_bytes']}:{at}")
    measure_add(self, stage)
    self.checkpoints[-1]["at"] = at


base.Measure.add = observed


def size_probe():
    sys.addaudithook(base.boundary)
    product, replay, manifest, _ = base.source_product()
    frame = base.frame_tool()
    source = replay.ArchiveProduct(product.manifest, sha256(product.manifest).hexdigest(),
                                   logical_root=product.logical, custody_root=product.content.parent.parent,
                                   content_root=product.content)
    distinct = set()
    with source.opened():
        for name, member in sorted(manifest["members"].items()):
            body = source.read({"path": member["original"], "sha256": member["sha256"], "bytes": member["bytes"]}, base.LIMIT)
            distinct.update(frame.parts(body) if name.endswith(".parquet") else [(0, body)])
        source.require_complete()
    return {"status": "DENSE_ORIGINAL_FRAME_SEGMENT_BUDGET_MEASURED", "scope": base.LABEL,
            "unique_frame_segment_bytes": sum(len(data) for _, data in distinct),
            "unique_frame_segments": len(distinct),
            "source_members": len(manifest["members"]),
            "source_logical_bytes": sum(member["bytes"] for member in manifest["members"].values()),
            "at": datetime.now(timezone.utc).isoformat()}


if __name__ == "__main__":
    try:
        name = os.environ.get("C140_DENSE_BOUNDS", "original")
        bounds = {"original": (8, 32), "dense-frame-32": (25, 32), "dense-36": (25, 36)}
        base.need(name in bounds, "EXACT_REHEARSAL_BUDGET_PROFILE_REQUIRED")
        frame_mib, allocated_mib = bounds[name]
        base.LIMIT, base.BUDGET = frame_mib << 20, allocated_mib << 20
        result = size_probe() if sys.argv[1:] == ["size-probe"] else base.main()
    except (AssertionError, OSError, TypeError, ValueError, KeyError, subprocess.SubprocessError, sqlite3.Error) as error:
        print(json.dumps({"status": "PRIVATE_DENSE_LIFECYCLE_REFUSED", "reason": str(error),
                          "private_file_budget_bytes": base.BUDGET, "container_cap_bytes": base.LIMIT},
                         ensure_ascii=False))
        raise SystemExit(75)
    print(json.dumps(result, ensure_ascii=False, indent=2))
