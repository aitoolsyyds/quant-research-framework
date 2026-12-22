"""Original Wave22 physical owner."""
from pathlib import Path

from controller import cli

if __name__ == "__main__":
    raise SystemExit(cli(globals(), Path(__file__).resolve(), 1))
