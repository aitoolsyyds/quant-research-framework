"""Recover only a proven post-compute/readback import failure under the original flock."""
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import fcntl
import os

import follow_cross_board as board

pair, A, HOME = board.pair, board.A, board.HERE


def main():
    wrapper_exit = HOME / "queue_board_owner.exit"
    wrapper_log = HOME / "queue_board_owner.log"
    assert wrapper_exit.read_text().strip() == "1"
    assert "TypeError: main() got an unexpected keyword argument 'lease_fd'" in wrapper_log.read_text()
    assert not (HOME / "VERIFICATION.json").exists() and not board.SUCCESS.exists()
    bound = A.read(board.BIND)
    predecessor = board.gate(bound)
    assert predecessor["ready"]
    admission = A.read(pair.RUN/"admission.json")
    assert admission["predecessors"] == predecessor
    assert all(A.process_identity(bound["fiscal_waiter"][k]) is None for k in ("pid","ppid"))
    native = {}
    for phase in ("compute","check"):
        exit_path = pair.RUN / f"{phase}.exit.json"
        result = A.read(exit_path)
        owner = A.read(pair.RUN / f"{phase}.identity.json")
        assert result["exit_code"] == 0 and result["source"] == "OWN_SUBPROCESS_WAIT"
        assert owner["ppid"] == bound["fiscal_waiter"]["pid"]
        assert result["pid"] == owner["pid"] and A.process_identity(owner["pid"]) is None
        native[phase] = A.pin(exit_path)
    assert len({A.read(A.checked(ref))["pid"] for ref in native.values()}) == 2
    source = HOME/"readback.py"
    spec = spec_from_file_location("_wave11_recovered_readback_own_file", source)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    assert Path(module.__file__).resolve() == source
    with A.HEAVY.open("rb") as shared:
        try:
            fcntl.flock(shared.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            return 75
        actual = os.fstat(shared.fileno())
        assert (actual.st_dev, actual.st_ino) == (admission["lock_device"], admission["lock_inode"])
        assert predecessor == board.gate(bound)
        start = {"at":A.now(),"scope":pair.SCOPE,"pid":os.getpid(),
                 "original_wrapper_exit":A.pin(wrapper_exit),"original_wrapper_log":A.pin(wrapper_log),
                 "original_native_exits":native,"explicit_local_readback":A.pin(source),
                 "no_compute_restarted":True,"no_check_restarted":True,
                 "heavy_lock_device":actual.st_dev,"heavy_lock_inode":actual.st_ino}
        A.save(HOME/"BOARD_READBACK_RECOVERY_STARTED.json",start)
        module.main(lease_fd=shared.fileno())
        result = {"at":A.now(),"scope":pair.SCOPE,"readback_only":True,
                  "proof":A.pin(HOME/"VERIFICATION.json"),"started":A.pin(HOME/"BOARD_READBACK_RECOVERY_STARTED.json")}
        A.save(HOME/"BOARD_READBACK_RECOVERY_VERIFIED.json",result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
