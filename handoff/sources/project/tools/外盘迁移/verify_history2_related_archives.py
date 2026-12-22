"""Replay the History2 archive consumers without overwriting their receipts."""

from contextlib import redirect_stdout
from importlib.util import module_from_spec, spec_from_file_location
from io import StringIO
import json
from pathlib import Path
import sys
from unittest.mock import patch


def load(path):
    spec = spec_from_file_location("history2_archive_" + path.stem, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def without_pid(data):
    return {key: value for key, value in data.items() if key != "pid"}


def comparison(wave):
    receipt = wave.OUT / "COMPARISON_READY.json"
    original = receipt.read_bytes()
    observed = {}

    def capture(path, data):
        assert path == receipt and not observed
        observed.update(data)

    with patch.object(wave, "write", capture):
        wave.check()
    assert receipt.read_bytes() == original
    assert without_pid(observed) == without_pid(json.loads(original))
    assert observed["status"] == "CHECKED" and not observed["differences"]
    assert observed["effects"] is False and observed["original_financial_source_reads"] == 0
    report = observed["report"]
    return {
        "months": list(report),
        "keys": sum(month["rows"] for month in report.values()),
        "state_samples": sum(month["samples"] for month in report.values()),
        "finite_samples": sum(month["finite_compared"] for month in report.values()),
        "original_financial_source_reads": 0,
    }


def verify(source, target):
    assert source.resolve(strict=True) == target.resolve(strict=True)
    root = source.parent
    if root.name == "real_wave_input_v1":
        root = root.parent
    sys.path.insert(0, str(root))
    if (root / "wave.py").is_file():
        with redirect_stdout(StringIO()) as stdout:
            load(root / "readback.py").main()
        readback = json.loads(stdout.getvalue())
        assert without_pid(readback) == without_pid(json.loads((root / "readback.json").read_bytes()))
        # The rolling preparation consumer requires these two paths to remain physical.
        for name in ("WAVE_NODES.json", "WAVE_RASTER.npz"):
            anchor = root / "real_wave_input_v1" / name
            assert anchor.resolve(strict=True) == anchor
        result = comparison(load(root / "wave.py"))
        result["verified_witnesses"] = sum(readback["outcomes"].values())
        return result

    recovery = load(root / "recover.py")
    recovery.setup()
    result = comparison(recovery.r.w)
    for phase in ("compute", "check"):
        native = root / "native" / "201903_201906"
        launch = json.loads((native / f"{phase}.launch.json").read_bytes())
        exit_receipt = json.loads((native / f"{phase}.exit.json").read_bytes())
        assert launch["identity"] == exit_receipt["identity"]
        assert exit_receipt["native_exit"] == 0 and exit_receipt["effects"] is False
        assert (native / f"{phase}.log").is_file()
    return result


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:])), ensure_ascii=False))
