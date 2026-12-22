"""Seal a real compact annual product at a newly authorized physical path."""
from collections import Counter
from pathlib import Path
import shutil
from uuid import uuid4

from shared import FACTORS, checked, need, pin, read, write

AUTHORISED = FACTORS / "V1.2全量验收/technical_wave17_private_replay"


def content(ref):
    return ref["bytes"], ref["sha256"]


def archive(output, destination, lane, source_ready):
    """Create new, content-addressed pins; preserve every source pin verbatim."""
    native = lane.native
    product = output / "runs" / str(native)
    source_native = product / str(native)
    checked(source_ready, product / "READY.json")
    root = read(product / "READY.json")
    live_native_ready, = root["natives"]
    native_ready = read(checked(live_native_ready, source_native / "READY.json"))
    need(destination.is_relative_to(AUTHORISED) and destination.resolve() == destination
         and not destination.exists() and len(native_ready["blocks"]) == len(lane.offsets) == 63
         and root["binding"] == native_ready["binding"] == lane.root["binding"]
         and root["keys"] == native_ready["keys"] == lane.root["keys"], "Whole computed product for sealed export")

    destination.parent.mkdir(parents=True, exist_ok=True)
    stage = destination.with_name("." + destination.name + "_archive_" + uuid4().hex)
    stage_out = stage / "runs" / str(native)
    stage_native = stage_out / str(native)
    stage_native.mkdir(parents=True)
    mapping = []

    def describe(source, temp, new):
        row = {"source": source, "archive": pin(temp) | {"path": str(destination / temp.relative_to(stage))}}
        if not new:
            need(content(row["archive"]) == content(source), "Identical sealed physical member")
        mapping.append(row)
        return row["archive"]

    def transfer(ref, expected, dest):
        source = checked(ref, expected)
        with source.open("rb") as stream, dest.open("xb") as target:
            shutil.copyfileobj(stream, target)
        return describe(ref, dest, False)

    def new_metadata(ref, target, document):
        write(target, document)
        return describe(ref, target, True)

    old_window = pin(source_native / "coordinate_window.parquet")
    window = transfer(old_window, source_native / "coordinate_window.parquet", stage_native / "coordinate_window.parquet")
    old_scope = pin(product / "SCOPE.json")
    need(read(Path(old_scope["path"])) == root["binding"], "Exact computed SCOPE")
    transfer(old_scope, product / "SCOPE.json", stage_out / "SCOPE.json")
    new_commits = []
    totals = Counter()
    for offset, previous in zip(lane.offsets, native_ready["blocks"], strict=True):
        name = f"block_{offset:03d}"
        old_block = source_native / name
        new_block = stage_native / name
        new_block.mkdir()
        commit = read(checked(previous, old_block / "COMMIT.json"))
        frozen = read(lane.commits[offset])
        keys = ("binding", "dates", "native", "canonical", "states", "keys")
        need(all(commit[k] == frozen[k] for k in keys)
             and commit["window"] == old_window and len(commit["tables"]) == 7
             and commit["tables"].keys() == frozen["tables"].keys(), "Original frozen commit fields")
        tables = {}
        for kind, ref in commit["tables"].items():
            need(content(ref) == content(frozen["tables"][kind]), "Original frozen payload digest")
            tables[kind] = transfer(ref, old_block / f"{kind}.parquet", new_block / f"{kind}.parquet")
        totals.update(commit["states"])
        new_commits.append(new_metadata(previous, new_block / "COMMIT.json",
                                         commit | dict(tables=tables, window=window)))

    need(totals == native_ready["states"] == root["states"] == lane.root["states"], "Full archive state counts")
    archived_native = new_metadata(live_native_ready, stage_native / "READY.json", native_ready | dict(blocks=new_commits))
    archived_root = new_metadata(source_ready, stage_out / "READY.json", root | dict(natives=[archived_native]))
    evidence = dict(status="SEALED_PHYSICAL_PRODUCT", native=native, source_ready=source_ready,
                    archive_ready=archived_root, hierarchy=mapping, parquet_count=63*7 + 1,
                    original_frozen_ready=lane.case["ready"], keys=root["keys"], states=root["states"],
                    real_computation=False, physical_value_bytes_preserved=True)
    write(stage / "ARCHIVE_PROVENANCE.json", evidence)
    stage.rename(destination)
    for relation in mapping:
        checked(relation["source"])
        checked(relation["archive"])
    return pin(destination / "ARCHIVE_PROVENANCE.json"), archived_root
