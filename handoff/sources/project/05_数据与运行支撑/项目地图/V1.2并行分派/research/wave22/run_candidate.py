"""Use the two candidate modules with the original Portal on isolated state."""
import importlib.util
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
PORTAL = PROJECT/"05_数据与运行支撑/Investment_OS_2.0"


def load_candidate():
    sys.path.insert(0, str(PORTAL))
    from domains import opportunities
    for name, source in (("store","opportunities_store.py"),("macys_evidence_supplement","macys_evidence_supplement.py")):
        qualified = f"domains.opportunities.{name}"
        spec = importlib.util.spec_from_file_location(qualified, HERE/source)
        module = importlib.util.module_from_spec(spec)
        if name == "store":
            module.__file__ = str(PORTAL/"domains/opportunities/store.py")
        sys.modules[qualified] = module
        spec.loader.exec_module(module)
        setattr(opportunities,name,module)
    return opportunities.macys_evidence_supplement


if __name__ == "__main__":
    mode, *args = sys.argv[1:]
    if mode not in ("intake","serve") or args.count("--state-dir") != 1:
        raise SystemExit("Choose intake or serve and supply an isolated --state-dir")
    state = Path(args[args.index("--state-dir")+1]).resolve()
    if state == HERE or not state.is_relative_to(HERE):
        raise SystemExit("Use an isolated directory inside wave22")
    supplement = load_candidate()
    sys.argv = [sys.argv[0],*args]
    if mode == "serve":
        import serve
        serve.main()
    else:
        supplement.main()
