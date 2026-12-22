"""Creditless restart optimization for SHA-identical blocks checked by the original reader."""
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile
from types import CodeType, FunctionType, ModuleType

HERE = Path(__file__).resolve().parent
REPLAY = HERE.parent / "replay.py"
REPLAY_SHA = "b999dcb00aa43220cc219bb6fef83844f7755a681bac7c209a664a0801f56d6a"
ANNUAL_SHA = "7e544a3be83a06a710f8cc335cfb5cd3bb95103005ba7534ac0a0216785f1311"
COMPACT_SHA = "7786571189dbb84aa8d539f231dc0b5623408f5a3e58eaf9f3ff91da2397942e"
WIRE_BOOK_SHA = "dfc1d3fa4dbb7c9c331bc285e6868304a911b4868859162c189a45c5d77bbefa"
VERSION = "C140_RESTART_SIDECAR_V1"
BENCHMARK_SHA = "d98da899595ee88cf75aa91a48f74faf839557daba7b15a090a31d3db8774746"
LEGACY_OBSERVED = {(122988, "2010"): 1, (641950, "2025"): 2}
CREDIT = "COMMITTED_OUTPUT_REPLAY_ZERO_FORMAL_CREDIT"
LIMIT = 2 << 20
IDENTITY = ("canonical", "binding", "native", "dates", "window", "keys", "states")


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def sealed_source(path, checksum):
    need(path.resolve() == path and path.is_file(), "EXACT_ORIGINAL_SOURCE_PATH")
    raw = path.read_bytes()
    need(sha256(raw).hexdigest() == checksum, "SEALED_ORIGINAL_SOURCE_DRIFT:" + str(path))
    return raw


_R = ModuleType("_previous_proven_c140_prefix_replay")
_R.__file__ = str(REPLAY)
exec(compile(sealed_source(REPLAY, REPLAY_SHA), str(REPLAY), "exec"), vars(_R))


def ref_for(path, raw):
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def pin(path):
    need(path.resolve() == path and path.is_file() and path.stat().st_size <= LIMIT, "EXACT_BOUNDED_CONTROL_FILE")
    with path.open("rb") as stream:
        raw = stream.read(LIMIT + 1)
    need(len(raw) <= LIMIT, "CONTROL_FILE_TOO_LARGE")
    return ref_for(path, raw)


def load(ref):
    path = Path(ref["path"])
    return json.loads(_R.content(path, ref, LIMIT))


@dataclass(frozen=True)
class Scope:
    """The already authorized one-native request, independent of the sidecar contents."""
    owner: Path
    native: int
    year: str
    namespace: int
    profile: str
    binding: dict
    window: dict
    catalog: frozenset
    credit_class: str = CREDIT

    def document(self):
        need(self.owner.is_absolute() and self.owner.resolve() == self.owner and self.owner.name == str(self.native),
             "EXACT_ORIGINAL_NATIVE_OUTPUT_OWNER")
        need(type(self.native) is int and str(self.year).isdigit() and len(self.year) == 4
             and type(self.namespace) is int and self.namespace in (1, 2) and bool(self.profile),
             "EXACT_ORIGINAL_NUMERIC_NAMESPACE")
        need(self.binding["scope"] == [self.native] and self.binding["format"] == "NATIVE_SHARED_COMPACT_V1"
             and self.binding["chunk_days"] == 4 and len(self.catalog) == 316 and self.credit_class == CREDIT
             and Path(self.window["path"]) == self.owner / "coordinate_window.parquet",
             "EXACT_C140_BINDING_AND_CREDIT_CLASS")
        return {"native": self.native, "year": self.year, "namespace": self.namespace, "profile": self.profile,
                "owner": str(self.owner), "binding": self.binding, "window": self.window,
                "catalog_sha256": _R.digest(sorted(self.catalog)), "credit_class": self.credit_class}


def collect_original_witness(scope, ordered_refs, codec, book_factory, original_reader):
    """Rerun only the original C140 readback over the approved committed prefix."""
    scope.document()
    window = codec.Window(codec.table_from_pin(scope.window, "window", 16 << 20))
    book = book_factory(codec)
    states = {}
    visits = sha256()
    rows = []

    def observe(record):
        namespace = record.get("source_namespace_id")
        need(namespace is None or namespace == scope.namespace, "ORIGINAL_WITNESS_RAW_NAMESPACE_DRIFT")
        visits.update(codec.fiscal.line(record))

    for ref in ordered_refs:
        path = Path(ref["path"])
        need(path.parent.parent == scope.owner and path.name == "COMMIT.json", "ORIGINAL_WITNESS_OWNER_MISMATCH")
        commit = load(ref)
        need(commit["window"] == scope.window and commit["binding"] == scope.binding and commit["native"] == scope.native,
             "ORIGINAL_WITNESS_FROZEN_COORDINATES_MISMATCH")
        keys, hit = original_reader(codec, commit, path.parent, book, window, absorb=True, visit=observe)
        need(keys == _R.grid(scope.native, commit["dates"], scope.catalog) and hit == commit["states"],
             "ORIGINAL_WITNESS_KEYS_OR_STATES_MISMATCH")
        rows.append({"commit": ref, "grid_sha256": _R.digest(sorted(keys)), "identity": {k: commit[k] for k in IDENTITY}})
        for label, count in hit.items():
            states[label] = states.get(label, 0) + count
    return {"scope": scope.document(), "native": scope.native, "year": scope.year,
            "binding": scope.binding, "window": scope.window, "ordered_commits": ordered_refs, "blocks": rows,
            "original_prefix_wire_sha256": visits.hexdigest(), "original_prefix_states": states, "formal_credit": 0}


def check_custody(attestation, wait_ref, custody_ref):
    wait, custody = load(wait_ref), load(custody_ref)
    exit_code = wait.get("actual_exit", wait.get("native_exit"))
    need(wait["source"] in {"OWN_SUBPROCESS_WAIT", "ACTUAL_PARENT_WAIT"} and type(exit_code) is int and exit_code == 0,
         "ORIGINAL_READBACK_SUPERVISOR_DID_NOT_EXIT_ZERO")
    if custody["status"] == "VERIFIED_PRIVATE_RESTART_STAGE_AB_FULL_CHAIN_UNMEASURED":
        completed = load(custody["result"])
        need(custody_ref["sha256"] == BENCHMARK_SHA and custody["actual_wait"] == wait_ref and completed["pid"] == wait["pid"]
             and completed["status"] == "PASS_PRIVATE_PINNED_PREFIX_REPLAY"
             and any(c["source_proof"] == attestation for c in custody["cases"])
             and any(c["proof"] == attestation and c["all_replayed_rows_original_wire_exact"] is True for c in completed["cases"]),
             "ATTESTATION_NOT_PRODUCED_BY_THE_SEALED_ORIGINAL_READBACK")
    elif custody["status"] == "ORIGINAL_C140_PREFIX_READBACK_CUSTODY_V1":
        report = load(wait["stdout"])
        launched = load(wait["launch"])
        need(launched["source"] == "ACTUAL_CHILD_LAUNCH" and launched["pid"] == wait["pid"],
             "READBACK_CUSTODY_REQUIRES_ACTUAL_LAUNCH_IDENTITY")
        need(custody["wait"] == wait_ref and custody["attestation"] == attestation
             and report["status"] == "PASS_ORIGINAL_C140_PREFIX_FULL_READBACK"
             and report["pid"] == wait["pid"] and report["attestation"] == attestation
             and report["formal_credit"] == custody["formal_credit"] == 0,
             "ATTESTATION_NOT_PRODUCED_BY_THE_GENUINE_READBACK_CHILD")
    else:
        raise ValueError("UNSUPPORTED_ORIGINAL_READBACK_CUSTODY_VERSION")


def authority_document(scope, witnessed, prior_attestation, prior_supervisor_wait, original_custody):
    """Prepare a creditless envelope over an externally pinned original readback."""
    need(witnessed == load(prior_attestation), "ATTESTATION_INPUT_MUST_MATCH_PIN")
    check_custody(prior_attestation, prior_supervisor_wait, original_custody)
    binding = scope.document()
    if witnessed.get("scope") is not None:
        need(witnessed["scope"] == binding and type(witnessed["formal_credit"]) is int and witnessed["formal_credit"] == 0,
             "ORIGINAL_WITNESS_CANNOT_CROSS_SCOPE_OR_CREDIT")
    else:
        need(original_custody["sha256"] == BENCHMARK_SHA
             and LEGACY_OBSERVED.get((scope.native, scope.year)) == scope.namespace
             and scope.profile == "PRICE265_NATIVE_HISTORY_ASOF_XNAS_DAILY_V1_CANDIDATE", "UNBOUND_LEGACY_NAMESPACE_OR_PROFILE")
    need(witnessed["binding"] == binding["binding"] and witnessed["window"] == binding["window"]
         and witnessed["native"] == binding["native"] and str(witnessed["year"]) == binding["year"]
         and len(witnessed["ordered_commits"]) == len(witnessed["blocks"]) > 0,
         "ATTESTED_SECURITY_YEAR_OR_SOURCE_SCOPE_CHANGED")
    blocks = []
    offsets = []
    for ref, earlier in zip(witnessed["ordered_commits"], witnessed["blocks"], strict=True):
        path = Path(ref["path"])
        need(path.name == "COMMIT.json" and path.parent.parent == scope.owner, "ATTESTED_BLOCK_OWNER_REQUIRED")
        offsets.append(int(path.parent.name.removeprefix("block_")))
        need(path.parent.name == f"block_{offsets[-1]:03d}", "EXACT_FROZEN_BLOCK_NAME")
        commit = load(ref)
        need(earlier["commit"] == ref and earlier["identity"] == {k: commit[k] for k in IDENTITY}
             and commit["binding"] == scope.binding and commit["native"] == scope.native and commit["window"] == scope.window
             and all(day.startswith(scope.year + "-") for day in commit["dates"]), "ORIGINAL_CANONICAL_ATTESTATION_DRIFT")
        grid = _R.grid(scope.native, commit["dates"], scope.catalog)
        need(earlier["grid_sha256"] == _R.digest(sorted(grid)) and len(grid) == commit["keys"]
             and sum(commit["states"].values()) == commit["keys"], "ORIGINAL_GRID_OR_STATE_COUNTS_CHANGED")
        blocks.append(earlier)
    need(offsets == list(range(offsets[0], offsets[0] - 4 * len(offsets), -4)),
         "SIDE_CAR_BLOCKS_MUST_BE_ONE_DESCENDING_CONSECUTIVE_PREFIX")
    return {"version": VERSION, "scope": binding, "credit": 0,
            "original_attestation": prior_attestation, "original_supervisor_wait": prior_supervisor_wait,
            "original_custody": original_custody, "blocks": blocks}


def publish(path, bundle):
    """Land one immutable authority file and reread it. Abandoned drafts are inert."""
    need(path.name == "REPLAY_AUTHORITY_V1.json" and path.resolve() == path and path.parent.is_dir(),
         "EXACT_PRIVATE_AUTHORITY_FILE_REQUIRED")
    raw = _R.wire(bundle)
    need(len(raw) <= LIMIT, "AUTHORITY_BODY_TOO_LARGE")
    desired = ref_for(path, raw)
    fd, draft = tempfile.mkstemp(prefix=".authority-v1-pending-", dir=path.parent)
    scratch = Path(draft)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(scratch, path, follow_symlinks=False)
        except FileExistsError:
            need(pin(path) == desired, "PRESERVE_DIFFERENT_EXISTING_AUTHORITY")
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        need(pin(path) == desired, "ATOMIC_AUTHORITY_READBACK_DRIFT")
        return desired
    finally:
        scratch.unlink(missing_ok=True)


class Dispatch:
    """One native and one fresh original Book per invocation. Never repairs bad bytes."""

    def __init__(self, *, scope, authority, original_reader):
        self.scope = scope
        self.original_reader = original_reader
        self.blocks = []
        self.cursor = 0
        self.selected_book = None
        self.events = []
        if authority is None or not os.path.lexists(authority["path"]):
            self.events.append({"decision": "ORIGINAL_READBACK_MISSING_APPROVED_AUTHORITY"})
            return
        envelope = load(authority)
        need(envelope["version"] == VERSION and type(envelope["credit"]) is int and envelope["credit"] == 0,
             "SIDE_CAR_SCHEMA_OR_CREDIT_REFUSED")
        need(envelope["scope"] == scope.document(), "SIDE_CAR_CANNOT_CROSS_SCOPE_NAMESPACE_OR_CREDIT")
        attestation = envelope["original_attestation"]
        calculated = authority_document(scope, load(attestation), attestation, envelope["original_supervisor_wait"],
                                        envelope["original_custody"])
        need(calculated == envelope, "SIDE_CAR_DIFFERS_FROM_ORIGINAL_FULL_READBACK")
        self.blocks = envelope["blocks"]

    def __call__(self, codec, commit, folder, book, window, *, absorb, visit=None):
        if not absorb or visit is not None:
            if absorb:
                # A per-row consumer proved this block through the original reader.
                # Continue using that same route for the rest of this session.
                self.blocks = []
            self.events.append({"decision": "ORIGINAL_NEW_BLOCK_OR_ROW_VISITOR", "path": str(folder)})
            return self.original_reader(codec, commit, folder, book, window, absorb=absorb, visit=visit)
        if not self.blocks or self.cursor == len(self.blocks):
            self.events.append({"decision": "ORIGINAL_SEMANTIC_READBACK_UNATTESTED_BLOCK", "path": str(folder)})
            return self.original_reader(codec, commit, folder, book, window, absorb=True)
        attested = self.blocks[self.cursor]
        path = folder / "COMMIT.json"
        need(folder.parent == self.scope.owner and str(path) == attested["commit"]["path"],
             "SIDE_CAR_BLOCK_ORDER_OR_OWNER_REFUSED")
        checked = load(attested["commit"])
        need(checked == commit and {k: commit[k] for k in IDENTITY} == attested["identity"],
             "SIDE_CAR_COMMIT_PIN_DIFFERS_FROM_ORIGINAL")
        if self.selected_book is None:
            need(not book.items and not book.pending and not book.groups, "ORIGINAL_BOOK_MUST_START_EMPTY")
            add_path = Path(book.add.__code__.co_filename)
            checksum = COMPACT_SHA if add_path.name == "compact.py" else WIRE_BOOK_SHA
            sealed_source(add_path, checksum)
            sealed_source(Path(book.import_assets.__code__.co_filename), COMPACT_SHA)
            self.selected_book = book
        need(self.selected_book is book, "ORIGINAL_BOOK_CHANGED_MID_PREFIX")
        target = _R.grid(self.scope.native, commit["dates"], self.scope.catalog)
        need(_R.digest(sorted(target)) == attested["grid_sha256"] and len(target) == commit["keys"],
             "SIDE_CAR_FROZEN_GRID_DRIFT")
        assets, size, _ = _R.read_shared(commit, folder, window)
        need(assets.schema.equals(self.original_reader.__globals__["ASSETS"]), "ORIGINAL_SHARED_ARROW_SCHEMA")
        book.import_assets(assets.to_pylist())
        self.cursor += 1
        self.events.append({"decision": "REUSE_ORIGINAL_CANONICAL_ATTESTATION", "bytes_checked": size, "path": str(folder),
                            "original_commit": attested["commit"], "formal_credit": 0})
        return target, commit["states"]


def contextual_run(original_run, scope, authority, events):
    """Build a next-try candidate in a private process with a pre-approved one-native scope."""
    code = original_run.__code__
    path = Path(code.co_filename)
    approved_code = compile(sealed_source(path, ANNUAL_SHA), str(path), "exec")
    frozen, = (c for c in approved_code.co_consts if isinstance(c, CodeType) and c.co_name == "run")
    current_reader = original_run.__globals__["read_committed"]
    reader_path = Path(current_reader.__code__.co_filename)
    approved_reader = compile(sealed_source(reader_path, COMPACT_SHA), str(reader_path), "exec")
    frozen_reader, = (c for c in approved_reader.co_consts if isinstance(c, CodeType) and c.co_name == "read_committed")
    need(code == frozen and current_reader.__code__ == frozen_reader and code.co_freevars == (),
         "EXACT_ORIGINAL_ANNUAL_AND_C140_READER_REQUIRED")
    # All uses of the original runner's approved globals and original entry
    # points survive, except for this per-invocation reader. No module mutation.
    scoped = scope.document()

    def run(req, out, *, appointments, targets, stop_after=None, reference=None):
        original_binding = {"scope": sorted(targets), "mode": req["mode"], "format": "NATIVE_SHARED_COMPACT_V1",
                            "input": req["input_manifest_sha256"], "schedule": req["target_sha256"],
                            "chunk_days": req["chunk_days"]}
        need(original_binding == scoped["binding"] and set(targets) == {scope.native}
             and req["year"] == scope.year and req["production_profile"] == scope.profile
             and out / str(scope.native) == scope.owner,
             "RUNTIME_REQUEST_DOES_NOT_MATCH_INDEPENDENTLY_APPROVED_SCOPE")
        dispatcher = Dispatch(scope=scope, authority=authority, original_reader=current_reader)
        call = FunctionType(code, original_run.__globals__ | {"read_committed": dispatcher},
                            original_run.__name__, original_run.__defaults__, original_run.__closure__)
        call.__kwdefaults__ = original_run.__kwdefaults__
        events.extend(dispatcher.events)
        dispatcher.events = events
        return call(req, out, appointments=appointments, targets=targets, stop_after=stop_after, reference=reference)

    return run
