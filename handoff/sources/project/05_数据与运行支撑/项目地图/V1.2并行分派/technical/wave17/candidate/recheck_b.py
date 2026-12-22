"""Wait outside the benchmark, then retry both original NS2 checks on computed products."""
import fcntl
from pathlib import Path
import sys
from time import sleep

from driver import now, run_worker
from shared import WAVE, checked, need, read, write


def main():
    name, = sys.argv[1:]
    run = WAVE / name
    need(run.parent == WAVE and run.name.startswith("run_"), "Exact existing run")
    failed = read(run / "processes/641950_b_cold.json")
    stderr = checked(failed["stderr"]).read_text()
    need(failed["exit"] == 1 and "PIN_PATH_SIZE_OR_SCOPE" in stderr
         and "ns2_extra_metadata_qa" in stderr, "Exact private resolver failure only")
    for side in ("cold", "hot"):
        tail = read(run / "processes" / f"641950_{side}_06.json")
        ready = read(checked(tail["receipt"]))["result"]
        need(tail["exit"] == 0 and ready["complete"] and ready["keys"] == 79000,
             "B retry must use the unchanged fully computed products")
        checked(ready["ready"])
    write(run / "B_ARCHIVE_RECHECK_QUEUED.json", dict(at=now(), native=641950,
          condition="Original Wave17 driver has released the same private lock", failed_wait=failed))
    with (run / "driver.lock").open("ab") as lock:
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                sleep(5)
        need((run / "complete_WAIT.json").is_file(), "Original complete driver wait is required")
        exits = {side: run_worker(run, f"641950_b_{side}_retry", 641950, "b_" + side)
                 for side in ("cold", "hot")}
        write(run / "B_RECHECK_WAIT.json", dict(at=now(), actual_exits=exits))
        return any(exits.values())


if __name__ == "__main__":
    raise SystemExit(main())
