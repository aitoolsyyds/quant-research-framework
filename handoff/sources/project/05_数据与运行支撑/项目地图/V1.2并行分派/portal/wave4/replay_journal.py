"""Apply and inspect wave4 observations. The outbox is read-only after enqueue."""
import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "wave2"))
from local_portal import Journal, checked


class InterruptedJournal(Journal):
    @contextmanager
    def connect(self, write=False):
        with super().connect(write) as db:
            yield db
            if write:
                print("STAGED_BEFORE_COMMIT", flush=True)
                sys.stdin.read()


def snapshot(journal):
    with journal.connect() as db:
        stored = [checked(row) for row in db.execute("SELECT body,digest FROM observations ORDER BY sequence")]
        queued = [checked(row) for row in db.execute("SELECT body,digest FROM outbox ORDER BY sequence")]
        sent, = db.execute("SELECT COUNT(*) FROM inbox").fetchone()
        integrity, = db.execute("PRAGMA integrity_check").fetchone()
    return {"observations": stored, "pending": queued, "inbox_rows": sent, "integrity_check": integrity}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--db", required=True, type=Path)
    commands = cli.add_subparsers(dest="command", required=True)
    for name in ("apply", "interrupt-before-commit"):
        commands.add_parser(name).add_argument("--request", required=True, type=Path)
    commands.add_parser("read")
    args = cli.parse_args()
    cls = InterruptedJournal if args.command == "interrupt-before-commit" else Journal
    journal = cls(args.db)
    if args.command == "read":
        output = snapshot(journal)
    else:
        payload = json.loads(args.request.read_bytes())
        output = journal.evaluate(payload, ["weekly_ready"])
    print(json.dumps(output, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
