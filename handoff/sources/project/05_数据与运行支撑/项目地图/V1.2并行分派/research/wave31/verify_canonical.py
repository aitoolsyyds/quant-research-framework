"""Repeat the ETF acceptance against the original app modules."""
from pathlib import Path
import sys

import verify


def load_canonical():
    sys.path.insert(0, str(verify.PORTAL))
    from domains.historical_performance import asset_research, asset_research_routes, etf_close_preview

    canonical = verify.PORTAL / "domains/historical_performance"
    for module in (asset_research, asset_research_routes, etf_close_preview):
        assert Path(module.__file__).resolve().parent == canonical.resolve()


def main():
    args = sys.argv[1:]
    if args and args[0] in {"cli", "portal"}:
        mode, *args = args
        assert args.count("--state-dir") == 1
        state_dir = Path(args[args.index("--state-dir") + 1]).resolve()
        assert state_dir != verify.HERE and state_dir.is_relative_to(verify.HERE)
        load_canonical()
        sys.argv[1:] = args
        if mode == "cli":
            from domains.historical_performance.asset_research import main as entry
        else:
            from serve import main as entry
        entry()
        return

    verify.CANDIDATE = str(Path(__file__).resolve())
    verify.INJECTION = verify.INJECTION.replace("from run_candidate import load_candidate", "from verify_canonical import load_canonical").replace("load_candidate()", "load_canonical()")
    verify.load_candidate = load_canonical
    verify.main()


if __name__ == "__main__":
    main()
