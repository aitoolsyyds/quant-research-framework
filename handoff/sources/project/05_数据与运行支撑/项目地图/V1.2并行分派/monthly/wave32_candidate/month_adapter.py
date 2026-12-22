"""Use the same inherited-lease monthly adapter and exact private owner."""

from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from borrow import execute

execute(globals())
