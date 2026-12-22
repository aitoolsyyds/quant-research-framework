"""Bind the unchanged original monthly adapter to the isolated new owner."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from reuse import execute

execute(globals())
