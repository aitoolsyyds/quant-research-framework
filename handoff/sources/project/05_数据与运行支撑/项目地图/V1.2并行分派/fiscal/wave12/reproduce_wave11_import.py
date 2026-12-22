"""Replay the original import sequence without launching a native numerical process."""
import importlib
from importlib.util import find_spec
import inspect
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
WAVE11 = HERE.parent / "wave11"
sys.path.insert(0, str(WAVE11))
import follow_cross_board as previous

pair, A = previous.pair, previous.A


def main():
    states = []

    def trace(step):
        selected = find_spec("readback")
        states.append({"step":step,"selected":selected.origin,"cached":getattr(sys.modules.get("readback"),"__file__",None),
                       "wave10_index":sys.path.index(str(WAVE11.parent/"wave10")) if str(WAVE11.parent/"wave10") in sys.path else None,
                       "wave11_index":sys.path.index(str(WAVE11))})

    trace("entry")
    previous.gate(A.read(previous.BIND))
    trace("board handoff")
    try:
        pair.admitted(A.pin(pair.STAGING)["sha256"])
    except AssertionError:
        # Historical control may move after the initial forensic run. Import precedence remains observable.
        pass
    trace("historical collector/admission")
    pair.previous_launcher()
    trace("native launcher imported")
    selected = importlib.import_module("readback")
    assert Path(selected.__file__).resolve() == WAVE11.parent / "wave10/readback.py"
    assert str(inspect.signature(selected.main)) == "()"
    try:
        selected.main(lease_fd=-1)
    except TypeError as exc:
        assert "unexpected keyword argument 'lease_fd'" in str(exc)
        error = str(exc)
    else:
        raise AssertionError("historical TypeError did not reproduce")
    print(json.dumps({"trace":states,"reproduced":error,"imported":A.pin(Path(selected.__file__)),
                      "intended":A.pin(WAVE11/"readback.py"),
                      "original_outer_exit":int((WAVE11/"queue_board_owner.exit").read_text())},ensure_ascii=False,indent=2))


if __name__ == "__main__":
    main()
