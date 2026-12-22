"""Run the original 02 CLI or local Portal using only the candidate registration module."""
import importlib.util
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"


def load_candidate():
    sys.path.insert(0, str(PORTAL))
    from domains import historical_performance

    for leaf in ("research_registration", "feedback"):
        name = "domains.historical_performance." + leaf
        spec = importlib.util.spec_from_file_location(name, HERE / "candidate" / (leaf + ".py"))
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
        setattr(historical_performance, leaf, module)


def block_source_reads(receiving):
    research_material = {"mara_case.json", "amtx_managed_case.json", "supplement_envelope.json",
                         "amtx_final_membership_registration.json", "ftse_final_web_archive.pdf",
                         "final_archive_headers.json", "public_capture.json"}

    def audit(event, args):
        if event == "import" and str(args[0]).split(".")[0] in {"pandas", "pyarrow"}:
            raise RuntimeError("RAW_ANALYSIS_DEPENDENCY_IN_MANAGED_PATH")
        if event == "open" and isinstance(args[0], str):
            path = Path(args[0])
            if path.suffix == ".parquet" or "staging_raw" in path.parts:
                raise RuntimeError("RAW_MARKET_SOURCE_IN_MANAGED_PATH")
            if not receiving and path.name in research_material:
                raise RuntimeError("RESEARCH_MATERIAL_OPENED_DURING_READBACK")

    sys.addaudithook(audit)


def main():
    mode, *args = sys.argv[1:]
    if mode not in {"serve", "feedback"} or args.count("--state-dir") != 1:
        raise SystemExit("Choose serve or feedback and supply one explicit --state-dir")
    index = args.index("--state-dir") + 1
    state = Path(args[index]).resolve()
    if state == HERE or not state.is_relative_to(HERE):
        raise SystemExit("Use an isolated state subdirectory of Wave 27")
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
