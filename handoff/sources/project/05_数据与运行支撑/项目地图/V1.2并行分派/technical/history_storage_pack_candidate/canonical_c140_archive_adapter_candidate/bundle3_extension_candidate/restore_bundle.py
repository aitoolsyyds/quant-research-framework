"""Exact bundle-3 binding for the original cold restore, confined to this candidate."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import struct
from types import ModuleType

HERE = Path(__file__).resolve().parent
EXPANDED = HERE.parent.parent / "frame_repack_expanded_candidate"
JOBS = HERE / "jobs"
BUNDLE = "bundle-3"
SCOPES = ("2010-122760", "2025-641950")
ARCHIVE_SHA = "ebd0b74b88bf96ec2f5117a9e63b0d2f9955e74f9be2164401a75af6211b6602"
ORIGINAL = EXPANDED / "cross_root_restore_candidate/restore_bundle.py"
ORIGINAL_SHA = "74c622168f03a6dbb8b823bf3a3a221925829efe174f830f92324fc18381ee8c"


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def pinned(path, digest):
    need(path.resolve(strict=True) == path and path.is_file(), "EXACT_PINNED_PATH")
    raw = path.read_bytes()
    need(sha256(raw).hexdigest() == digest, "EXACT_SOURCE_SHA:" + str(path))
    return raw


raw = pinned(ORIGINAL, ORIGINAL_SHA)
original = ModuleType("_original_c140_cold_restore")
original.__file__ = str(ORIGINAL)
exec(compile(raw, str(ORIGINAL), "exec"), vars(original))
need(BUNDLE not in original.BUNDLES and set(original.BUNDLES) == {"bundle-1", "bundle-2"}
     and original.EXPANDED == EXPANDED, "EXACT_ORIGINAL_RESTORE_SCOPE")
# Bind the unchanged original implementation in this new process only.
original.BUNDLES = {BUNDLE: list(SCOPES)}
original.JOBS = JOBS
BUNDLES = original.BUNDLES
VETTED = original.VETTED


def preflight(label, archive_override, expected_sha):
    need(label == BUNDLE and archive_override is None and expected_sha == ARCHIVE_SHA,
         "BUNDLE3_EXACT_FRAME_ONLY")
    verified = original.preflight(label, None, expected_sha)
    source, ref, summary, manifest, _ = verified
    need(ref["path"] == str(source) and ref["sha256"] == ARCHIVE_SHA and ref["bytes"] == 3_608_981
         and summary["keys"] == 86_268 and len(manifest["members"]) == 560
         and tuple(scope["label"] for scope in manifest["scopes"]) == SCOPES, "BUNDLE3_FROZEN_SCOPE_DRIFT")
    return verified


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", choices=BUNDLES)
    parser.add_argument("destination")
    parser.add_argument("--expect-sha256", required=True)
    parser.add_argument("--expected-device", type=int)
    try:
        arguments = parser.parse_args()
        preflight(arguments.bundle, None, arguments.expect_sha256)
        os.nice(12)
        resource.setrlimit(resource.RLIMIT_CPU, (190, 200))
        resource.setrlimit(resource.RLIMIT_FSIZE, (24 << 20, 24 << 20))
        arguments.intake = None
        original.restore(arguments)
    except (ValueError, PermissionError, OSError, struct.error, KeyError) as error:
        print(json.dumps(dict(status="RESTORE_REFUSED", reason=str(error)), ensure_ascii=False), flush=True)
        raise SystemExit(75)
