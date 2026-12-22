"""Bind the unchanged monthly adapter to the current private owner."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from reuse import execute

execute(globals())
