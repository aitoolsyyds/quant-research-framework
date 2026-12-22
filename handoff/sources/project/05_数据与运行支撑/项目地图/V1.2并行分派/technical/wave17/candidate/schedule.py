"""Pair identical fresh block ranges while alternating process order."""
from shared import checked, need, read

NATIVES = (641950, 122988)
PHASES = ((1, 12), (13, 12), (25, 12), (37, 12), (49, 12), (61, 2))


def complete_steps(run):
    preflight = read(run / "preflight_WAIT.json")
    need(preflight["status"] == "PASS", "Both frozen scenarios must pass the first native block")
    for native in NATIVES:
        path = run / "processes" / f"{native}_cold_00.json"
        receipt = read(path)
        evidence = read(checked(receipt["receipt"]))
        need(receipt["exit"] == 0 and evidence["status"] == "PASS" and evidence["pid"] == receipt["pid"]
             and evidence["prefix_count"] == 0 and evidence["result"]["published"] == 1, "Native first-block proof")

    steps = [(f"{native}_hot_00", native, "hot", 0, 1) for native in NATIVES]
    for native in NATIVES:
        for phase, (done, count) in enumerate(PHASES, 1):
            hot_first = (phase % 2 == 1) == (native == 641950)
            sides = ("hot", "cold") if hot_first else ("cold", "hot")
            steps.extend((f"{native}_{side}_{phase:02d}", native, side, done, count) for side in sides)
        steps.extend((f"{native}_b_{side}", native, "b_" + side, 0, 0) for side in ("cold", "hot"))
    return steps
