"""Use the actual 04 CLI or HTTP with the isolated ETF-close preview candidate."""
import importlib.util
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
PORTAL = PROJECT/"05_数据与运行支撑/Investment_OS_2.0"


def load_candidate():
    sys.path.insert(0,str(PORTAL))
    from domains import historical_performance
    for leaf in ("asset_research","etf_close_preview","asset_research_routes"):
        name = "domains.historical_performance."+leaf
        spec = importlib.util.spec_from_file_location(name,HERE/"candidate"/(leaf+".py"))
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
        setattr(historical_performance,leaf,module)
        if leaf == "asset_research":
            native_catalogs = PORTAL/"domains/historical_performance"
            for attr in ("CATALOG", "OCTOBER_CATALOG", "SPY_SAME_DAY_CATALOG"):
                setattr(module, attr, native_catalogs/getattr(module, attr).name)
            module.CASE_CATALOGS = {
                key: (native_catalogs/path.name, sha, scope)
                for key, (path, sha, scope) in module.CASE_CATALOGS.items()
            }


if __name__=="__main__":
    mode,*args = sys.argv[1:]
    if mode not in {"cli","portal"} or args.count("--state-dir")!=1:
        raise SystemExit("Choose cli or portal with exactly one --state-dir")
    i = args.index("--state-dir")+1
    target = Path(args[i]).resolve()
    if target==HERE or not target.is_relative_to(HERE):
        raise SystemExit("Use a new isolated state subtree in Wave 31")
    args[i] = str(target)
    load_candidate()
    sys.argv = [sys.argv[0],*args]
    if mode=="cli":
        from domains.historical_performance import asset_research
        asset_research.main()
    else:
        import serve
        serve.main()
