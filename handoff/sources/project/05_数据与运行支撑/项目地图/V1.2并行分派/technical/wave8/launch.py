"""Bind the verified Wave 7 adapter to the single Wave 8 owner."""
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys

WORK = Path(__file__).resolve().parent
WAVE7 = WORK.with_name("wave7")
NATIVE = 192451

spec = spec_from_file_location("_price265_wave7_launcher", WAVE7 / "launch.py")
upstream = module_from_spec(spec)
spec.loader.exec_module(upstream)
upstream.WORK = WORK
upstream.CANDIDATES = (NATIVE,)
sys.path.append(str(WAVE7))


def __getattr__(name):
    return getattr(upstream, name)
