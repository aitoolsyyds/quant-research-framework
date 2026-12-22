"""Run the unchanged native scheduler suite against the versioned candidate core."""
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

from acceptance import CATALOG, bound, doc, ref, require


def main(expected, original_test):
    require(ref(CATALOG)["sha256"] == expected, "UNAPPROVED_VERSION_CATALOG")
    release = doc(CATALOG)
    source = Path(release["legacy-serial"]["modules"]["pipeline.py"]["path"]).parent / "test_scheduler.py"
    require(ref(source)["sha256"] == original_test, "Original regression suite changed")
    with TemporaryDirectory(prefix="wave13-native-regressions-") as tmp:
        root = Path(tmp).resolve()
        scheduler = root / "scheduler_v2"
        fixture = root / "validation"
        scheduler.mkdir()
        fixture.mkdir()
        shutil.copyfile(source, scheduler / "test_scheduler.py")
        for dest, items in ((scheduler, release["inherited-pair"]["modules"]), (fixture, release["fixture"])):
            for name, pin in items.items():
                shutil.copyfile(bound(pin), dest / name)
        result = subprocess.run([sys.executable, "-B", str(scheduler / "test_scheduler.py")], timeout=120)
        return result.returncode


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
