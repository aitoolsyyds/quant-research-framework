"""One wave owner and an exact pair for the original Wave7 native adapter."""

from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys


WORK = Path(__file__).resolve().parent
WAVE7 = WORK.with_name("wave7")
PAIR = WORK / "PAIR.json"

spec = spec_from_file_location("_price265_wave7_launcher", WAVE7 / "launch.py")
upstream = module_from_spec(spec)
spec.loader.exec_module(upstream)
upstream.WORK = WORK
sys.path.append(str(WAVE7))


def read_pair():
    if not PAIR.is_file():
        return ()
    if PAIR.is_symlink() or PAIR.resolve() != PAIR:
        raise ValueError("PAIR_MUST_BE_CANONICAL")
    document = json.loads(PAIR.read_bytes())
    pair = document["natives"]
    if set(document) != {"natives"} or len(pair) != 2 or any(type(n) is not int for n in pair):
        raise ValueError("EXACT_TWO_INTEGER_NATIVE_IDS_REQUIRED")
    if not (0 < pair[0] < pair[1] and all(n % 64 == 3 for n in pair)):
        raise ValueError("EXACT_DISTINCT_SORTED_BUCKET03_NATIVE_IDS_REQUIRED")
    return tuple(pair)


CANDIDATES = upstream.CANDIDATES = read_pair()


def __getattr__(name):
    return getattr(upstream, name)
