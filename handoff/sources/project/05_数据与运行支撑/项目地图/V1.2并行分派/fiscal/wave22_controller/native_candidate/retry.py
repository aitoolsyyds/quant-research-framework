"""New owner for a verified cold retry of the preserved first Wave22 attempt."""
from pathlib import Path

from controller import cli

if __name__ == "__main__":
    raise SystemExit(cli(globals(), Path(__file__).resolve(), 2))
