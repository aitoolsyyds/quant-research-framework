"""Run the isolated native Portal or its historical feedback commands with candidate overlays."""
import importlib.util
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"


def load_candidate():
    sys.path.insert(0, str(PORTAL))
    from domains import historical_performance

    for name in ("research_registration", "feedback", "admitted_routes"):
        qualified = f"domains.historical_performance.{name}"
        spec = importlib.util.spec_from_file_location(qualified, HERE / "candidate" / f"{name}.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules[qualified] = module
        spec.loader.exec_module(module)
        setattr(historical_performance, name, module)
    return historical_performance


def block_raw_reads(research_read):
    def verify(event, arguments):
        if event == "import" and str(arguments[0]).split(".")[0] in {"pandas", "pyarrow"}:
            raise RuntimeError("RAW_ANALYSIS_DEPENDENCY_IN_MANAGED_PATH")
        if event == "open" and isinstance(arguments[0], (str, bytes)):
            path = str(arguments[0])
            if ("/Sharadar全历史_" in path or "/staging_raw/" in path or path.endswith(".parquet")
                    or research_read and "/research/wave14/" in path):
                raise RuntimeError("RAW_OR_REGISTRATION_SOURCE_OPEN_IN_MANAGED_PATH")

    for name in ("pandas", "pyarrow"):
        if name in sys.modules:
            raise RuntimeError("RAW_ANALYSIS_DEPENDENCY_IN_MANAGED_PATH")
    sys.addaudithook(verify)


def main():
    mode, *arguments = sys.argv[1:]
    if mode not in ("serve", "feedback"):
        raise SystemExit("Choose serve or feedback")
    state = Path(arguments[arguments.index("--state-dir") + 1]).resolve()
    if not state.is_relative_to(HERE) or state == HERE:
        raise SystemExit("Use a state subdirectory inside wave15")
    if mode == "serve" or "receive-research" in arguments or "read-research" in arguments:
        block_raw_reads(research_read="receive-research" not in arguments)
    modules = load_candidate()
    sys.argv = [sys.argv[0], *arguments]
    if mode == "serve":
        import serve
        serve.main()
    else:
        modules.feedback.main()


if __name__ == "__main__":
    main()
