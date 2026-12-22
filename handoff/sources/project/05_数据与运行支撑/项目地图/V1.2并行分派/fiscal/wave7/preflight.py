from pathlib import Path
import sys
from types import ModuleType

HOME = Path(__file__).resolve().parent
ROOT = HOME.parents[4]
V2 = ROOT / "因子研究与量化选股/Goal接手推进_2026-12-03/fiscal_future56_post_candidate_v2"


def collector(home=HOME, original=V2):
    sys.path[:0] = [str(home), str(original)]
    module = ModuleType("post_candidate")
    module.__file__ = str(original / "post.py")
    staged = home / "staged/post.py"
    exec(compile(staged.read_bytes(), str(staged), "exec"), module.__dict__)
    return module


if __name__ == "__main__":
    post = collector()
    context, official = post.T.lc.load()
    base = context["base"]
    april = post.mixed.april_candidate(post.T, base)
    print("APRIL_NATIVE_SOURCES_VERIFIED", april["structure_keys"])
    print("LIVE_SPECIAL_ROUTES_VERIFIED", list(post.mixed.accepted_records(post.T, base, official)))
    print("ORPHAN", list(post.T.N["verify_recovery"](base)))
    print("LEDGER_MODULE", post.T.L.__file__, post.T.L.NAMES)
