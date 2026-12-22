"""Read back version, lock and native-exit evidence without starting any tasks."""
from pathlib import Path

from integration import HERE, doc, ref, require


def verify_run(name, version):
    report = doc(HERE / name)
    pair = version == "inherited-pair"
    require(report["chosen_version"] == version and report["status"] == "PASS_SYNTHETIC_INTEGRATION",
            "Unexpected sandbox result")
    require((report["computed_overlap_seconds"] > 0) == pair, "Unexpected compute overlap")
    require(report["version_catalog"] == ref(HERE / "VERSION_CATALOG.json"), "Version catalog changed")
    require(report["held_after_native_readback"] == "DENIED" and report["available_after_close"] == "ACQUIRED",
            "Global lease evidence changed")
    require(report["private_available_after_close"] == {"month": "ACQUIRED", "daily": "ACQUIRED"},
            "Private lease release evidence changed")
    require([g["roles"] for g in report["at_gate"]] == ([["month", "daily"]] if pair else [["month"], ["daily"]])
            and all(g["outside_probe"] == "DENIED"
                    and g["private_probes"] == dict.fromkeys(g["roles"], "DENIED")
                    for g in report["at_gate"]), "Lease contention evidence changed")

    artifacts = {a["native_path"]: a["archived"] for a in report["native_artifacts"]}
    archive = (HERE / name).with_suffix(".native")
    require(len(artifacts) == 27 and len(list(p for p in archive.rglob("*") if p.is_file())) == 27,
            "Native artifact count changed")
    for saved in artifacts.values():
        path = Path(saved["path"])
        require(archive in path.parents and ref(path) == saved, "Archived native artifact changed")
    for role, observed in report["native_readback"].items():
        prefix = archive / role / "state/attempts" / observed["synthetic_task_id"]
        for stage, phase in (("compute", "compute-001"), ("check", "check-001")):
            native = doc(prefix / phase / "exit.json")
            require(native == observed[f"{stage}_exit"] and native["native_exit"] == native["supervisor_exit"] == 0,
                    "Native exit readback failed")
            for external in native["proofs"].values():
                require(artifacts[external["path"]]["sha256"] == external["sha256"], "Native proof identity changed")
        receipt = doc(prefix / "check-001/receipt.json")
        require(receipt["complete"] is True and receipt["status"] == "passed"
                and receipt["task_identity"] == observed["synthetic_task_identity"]
                and receipt["observed"]["counts"] == observed["coverage"]
                and all(row["expected"] == row["checked"] == 2 and row["differences"] == 0
                        for row in observed["coverage"].values()), "Native independent receipt readback failed")
    return len(artifacts)


if __name__ == "__main__":
    catalog = doc(HERE / "VERSION_CATALOG.json")
    modules = ("pipeline.py", "processes.py", "contracts.py", "state.py")
    for version in ("legacy-serial", "inherited-pair"):
        row = catalog[version]
        for pin in [row["modules"][name] for name in modules] + [row["monthly_phase_supervisor"]]:
            require(ref(Path(pin["path"])) == pin, "Catalog source digest changed")
    count = verify_run("SANDBOX_PAIR_2.json", "inherited-pair") + verify_run("SANDBOX_LEGACY_2.json", "legacy-serial")
    for tag, code in (("preflight_2", "0"), ("pair_2", "0"), ("legacy_2", "0"), ("rejected_2", "1")):
        require((HERE / f"{tag}.exit").read_text().strip() == code, "Unexpected shell exit")
    require("UNAPPROVED_VERSION_CATALOG" in (HERE / "rejected_2.log").read_text()
            and not (HERE / "SANDBOX_REJECTED_2.json").exists()
            and not (HERE / "SANDBOX_REJECTED_2.native").exists(), "Invalid catalog was not safely rejected")
    print(f"PASS independent readback: {count} archived artifacts, 8 native phases, two modes and one rejected selection")
