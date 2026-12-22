"""Cold-read authorized isolated commits with the frozen decoder and comparator."""
from collections import Counter
import fcntl
import os
from pathlib import Path
import resource
import sys

import launch

prior = launch.prior
E = launch.E


def verify(native):
    run = launch.configure(native)
    lock_fd = int(os.environ["V12_PRICE265_SHARED_LOCK_FD"])
    held, actual = os.fstat(lock_fd), prior.LOCK.stat()
    assert (held.st_dev, held.st_ino) == (actual.st_dev, actual.st_ino)
    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    sys.addaudithook(prior.only_owned_writes)
    manifest = launch.check_manifest(native)
    original = E.g.bound("adapter", launch.SCOPE)
    annual, entry, wire_book, base, request, spec, expected, targets = original.basis(native)
    _, codec, _, _ = base.runtime(request)
    book = wire_book(codec)
    out = run / "runs" / str(native)
    folder = out / str(native)
    root_pin = prior.pin(out / "READY.json")
    root = prior.read(out / "READY.json")
    binding = prior.read(out / "SCOPE.json")
    assert root["binding"] == binding
    assert binding == dict(chunk_days=4, format="NATIVE_SHARED_COMPACT_V1",
                           input=manifest["production_binding"], mode="prepared_real",
                           schedule=request["target_sha256"], scope=[native])
    assert root["keys"] == manifest["component_keys"] and root["effects"] is False
    assert root["natives"] == [prior.pin(folder / "READY.json")]
    nready = prior.read(folder / "READY.json")
    assert nready["binding"] == binding and nready["keys"] == root["keys"]
    days = targets[native]
    block_order = list(reversed(range(0, len(days), 4)))
    assert len(nready["blocks"]) == len(block_order)
    coord = prior.pin(folder / "coordinate_window.parquet")
    window = codec.Window(codec.table_from_pin(coord, "window", 16 << 20))
    source_frame = folder / "source_frame"
    source_pin = prior.pin(source_frame / "window.parquet")
    frame = prior.read(source_frame / "window_manifest.json")
    assert frame["binding"] == binding | dict(native=native, end=days[-1])
    assert {k: source_pin[k] for k in ("bytes", "sha256")} == frame["parquet"]
    boundary = prior.read(source_frame / "BOUNDARY.json")
    limits = boundary["boundary"]
    assert limits["native_id"] == native and limits["qualification_target_sha256"] == binding["schedule"]
    assert limits["verified_frame_set_sha256"] == E.digest(boundary["windows"])
    assert limits["input_complete_sha256"] == request["input_complete"]["sha256"]
    assert limits["native_index_sha256"] == request["native_index"]["sha256"]
    frozen_keys = {tuple(r) for r in manifest["prespecified_keys"]}
    wanted = expected["expected_rows"] + expected["stc_expected_rows"]
    samples = {tuple(r["key"]): r for r in wanted if tuple(r["key"]) in frozen_keys}
    dependencies = {tuple(r["key"]): r["ordered_close_role_dependencies"]
                    for r in E.original.doc(expected["ordered_dependencies"]) if tuple(r["key"]) in frozen_keys}
    assert samples.keys() == dependencies.keys() == frozen_keys
    sys.path.insert(0, str(prior.PIPE / "validation/price265_2010_44/stc_supplement"))
    from stc_reference import check_result_certificate

    cat = set(map(tuple, spec["catalog_components"]))
    found, tally, seen = set(), Counter(), set()

    def visit(row):
        assert row["actual_available_at"] is row["actual_published_at"] is None
        key = tuple(row[field] for field in annual.PRODUCER.KEY)
        if key in samples:
            assert key not in found
            annual.MATCH.probe.CHECK.compare_sample(row, samples[key], dependencies[key],
                                                   tol=expected["tolerance"],
                                                   check_stc=check_result_certificate)
            found.add(key)

    for offset, ref in zip(block_order, nready["blocks"], strict=True):
        block = folder / f"block_{offset:03d}"
        assert prior.pin(block / "COMMIT.json") == ref
        commit = prior.read(block / "COMMIT.json")
        slots = days[offset:offset+4]
        assert commit["window"] == coord and commit["binding"] == binding
        assert commit["native"] == native and commit["dates"] == slots
        keys, counts = entry.read_committed(codec, commit, block, book, window, absorb=True, visit=visit)
        assert keys == annual.expected_grid(cat, native, slots) and not seen.intersection(keys)
        seen.update(keys)
        tally.update(counts)
        assert resource.getrusage(resource.RUSAGE_SELF).ru_maxrss <= prior.CAP
    assert len(seen) == root["keys"] and dict(tally) == root["states"] == nready["states"]
    assert found == frozen_keys
    summary = dict(record=dict(native=native, keys=len(seen), samples=len(found), ready=root_pin),
                   states=dict(tally), sampled_keys=sorted(found), source_frame=source_pin,
                   checker_code=prior.pin(Path(__file__).resolve()),
                   structure_differences=0, numeric_differences=0, producer_formula_calls=0,
                   fresh_compact_decoder=True, original_comparator_and_tolerance=True,
                   original_native_check_status_preserved=True, formal_credit=0)
    prior.write(run / "READBACK.json", summary)
    print(f"{native}: {len(seen)} structural keys and {len(found)} frozen numeric samples, 0 differences")


if __name__ == "__main__":
    native, = sys.argv[1:]
    verify(int(native))
