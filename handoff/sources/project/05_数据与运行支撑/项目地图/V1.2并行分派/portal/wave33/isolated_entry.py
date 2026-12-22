"""Reuse the earlier isolated fixtures while invoking the new candidate's real entrypoints."""
import argparse
import importlib
import importlib.util
import os
from hashlib import sha256
import json
from pathlib import Path
import signal
import sys

WAVE = Path(__file__).resolve().parent
PROJECT = WAVE.parents[4]
V12 = WAVE.parents[1]
ENGINE = WAVE / "mirror/05_数据与运行支撑/Investment_OS_2.0"
sys.path.insert(0, str(ENGINE))

from domains.data_support import close_batches
from domains.user_config import managed_close as native
from domains.historical_performance import managed_week, managed_batch_close


def load_fixture(file):
    spec = importlib.util.spec_from_file_location("wave33_test_fixture", file)
    fixture = importlib.util.module_from_spec(spec)
    original = sys.path[:]
    try:
        spec.loader.exec_module(fixture)
    finally:
        sys.path[:] = original
    return fixture


def read(path):
    return json.loads(path.read_bytes())


def write(path, obj):
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n")


def hash_file(path):
    return sha256(path.read_bytes()).hexdigest()


def seed_actual(state, missing):
    fixture = load_fixture(WAVE.parent / "wave29/isolated_entry.py")
    fixture.WAVE = WAVE
    fixture.seed(state, missing)
    registry = state / "isolated_03_registry.json"
    spec = read(registry)
    sealed = WAVE.parent / "wave32/moderator_canonical_rerun/real_quote_partial/isolated_03_registry.json"
    spec["calendar"] = read(sealed)["calendar"]
    write(registry, spec)


def control_fixtures():
    fixture = load_fixture(WAVE.parent / "wave32/isolated_week_entry.py")
    fixture.WAVE = WAVE
    return fixture


def interruption(boundary, marker):
    if boundary == "after_03":
        def blocked_publish(*args, **kwargs):
            stop()
        managed_batch_close.publish = blocked_publish
    if boundary == "after_04":
        def blocked_week(*args, **kwargs):
            stop()
        managed_week.read = blocked_week

    def stop():
        write(marker, {"pid": os.getpid(), "boundary": boundary, "signal": "SIGKILL"})
        os.kill(os.getpid(), signal.SIGKILL)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--registry", type=Path)
    parser.add_argument("--seed-actual", type=Path)
    parser.add_argument("--seed-synthetic", type=Path)
    parser.add_argument("--missing", action="store_true")
    parser.add_argument("--synthetic-quotes", type=Path)
    parser.add_argument("--stop-at", choices=("after_03", "after_04"))
    parser.add_argument("--marker", type=Path)
    parser.add_argument("module", nargs="?")
    parser.add_argument("arguments", nargs=argparse.REMAINDER)
    a = parser.parse_args()
    native.replay.PROJECT = close_batches.PROJECT = PROJECT
    close_batches.PROVIDER = PROJECT / "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01"
    close_batches.LICENSE = close_batches.PROVIDER / "DATA_HANDOFF.md"
    close_batches.IDENTITY = close_batches.PROVIDER / "clean/tickers.parquet"
    if a.seed_actual:
        seed_actual(a.seed_actual.resolve(), a.missing)
        return
    if a.seed_synthetic:
        control_fixtures().seed(a.seed_synthetic.resolve())
        return
    if a.registry:
        native.REGISTRY = a.registry.resolve()
        assert native.REGISTRY.is_relative_to(WAVE)
        native.REGISTRY_SHA = hash_file(native.REGISTRY)
    if a.synthetic_quotes:
        control_fixtures().synthetic_feed(a.synthetic_quotes.resolve(), native.REGISTRY)
    if a.stop_at:
        marker = a.marker.resolve()
        assert marker.is_relative_to(WAVE)
        interruption(a.stop_at, marker)
    sys.argv = [a.module, *a.arguments]
    importlib.import_module(a.module).main()


if __name__ == "__main__":
    main()
