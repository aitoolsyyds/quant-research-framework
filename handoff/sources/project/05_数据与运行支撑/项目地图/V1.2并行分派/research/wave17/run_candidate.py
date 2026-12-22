"""Run the unchanged Portal or the native feedback CLI with the registration candidate."""
import importlib.util
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"


def load_candidate():
    sys.path.insert(0, str(PORTAL))
    from domains import historical_performance

    name = "domains.historical_performance.research_registration"
    spec = importlib.util.spec_from_file_location(name, HERE / "candidate/research_registration.py")
    registration = importlib.util.module_from_spec(spec)
    sys.modules[name] = registration
    spec.loader.exec_module(registration)
    historical_performance.research_registration = registration
    return registration


def block_source_reads(receiving):
    def audit(event, arguments):
        if event == "import" and str(arguments[0]).split(".")[0] in {"pandas", "pyarrow"}:
            raise RuntimeError("RAW_ANALYSIS_DEPENDENCY_IN_MANAGED_PATH")
        if event == "open" and isinstance(arguments[0], (str, bytes)):
            path = str(arguments[0])
            if ("/Sharadar全历史_" in path or "/staging_raw/" in path or path.endswith(".parquet")
                    or not receiving and ("/research/wave14/" in path or "/research/wave16/" in path
                                           or Path(path).name == "amtx_managed_case.json")):
                raise RuntimeError("RAW_OR_REGISTRATION_SOURCE_OPEN_IN_MANAGED_PATH")

    sys.addaudithook(audit)


def main():
    mode, *args = sys.argv[1:]
    if mode not in {"serve", "feedback"} or args.count("--state-dir") != 1:
        raise SystemExit("Choose serve or feedback and supply one explicit --state-dir")
    index = args.index("--state-dir") + 1
    state = Path(args[index]).resolve()
    if state == HERE or not state.is_relative_to(HERE):
        raise SystemExit("Use a state subdirectory inside wave17")
    args[index] = str(state)
    block_source_reads(receiving=mode == "feedback" and "receive-research" in args)
    load_candidate()
    sys.argv = [sys.argv[0], *args]
    if mode == "serve":
        import serve
        serve.main()
    else:
        from domains.historical_performance import feedback
        feedback.main()


if __name__ == "__main__":
    main()
