"""Read back the exact native month and publish it using the original monthly journal."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys

import finish
from compatibility import publisher, rehearse

HOME = Path(__file__).resolve().parent
OUT = HOME / "moderator_acceptance"
SCOPE = "month61.33.2012"
KEYS, SAMPLES = 32086, 1464
BASELINE, EXPECTED = (647, 18662889), (648, 18694975)


def save(name, body):
    target = OUT / name
    with target.open("x", encoding="utf-8") as stream:
        stream.write(json.dumps(body, ensure_ascii=False, indent=2) + "\n")
        stream.flush()
        os.fsync(stream.fileno())
    assert json.loads(target.read_bytes()) == body
    return target


def totals(axis):
    return axis["accepted_bucket_years"], axis["accepted_keys"]


def main(mode):
    runtime = finish.recovery.adapter()
    read, pin = runtime["doc"], runtime["pin"]
    verified, candidate = finish.bind_future_b(runtime)(runtime)
    assert (candidate["scope"], candidate["formal_keys"], candidate["independent_samples"]) == (SCOPE, KEYS, SAMPLES)
    assert verified["B_summary"]["differences"] == {"sample": 0, "structure": 0}
    assert len(verified["parts"]) == 18
    writer = publisher()
    shared = writer.shared
    if mode == "review":
        OUT.mkdir()
        save("candidate.json", candidate)
        proof = rehearse(writer, [candidate], OUT)
        assert totals(proof["initial"]) == BASELINE and totals(proof["copied"]) == EXPECTED
        assert proof["original_journal_recovered"] == [SCOPE] and proof["replay_added"] == []
        return save("independent_rehearsal.json", proof)

    assert mode == "formal" and candidate == read(OUT / "candidate.json")
    proof = read(OUT / "independent_rehearsal.json")
    assert proof["formal_write"] is False and proof["original_journal_recovered"] == [SCOPE]
    posted = writer.publish(shared.CTL, [candidate])
    before_replay = shared.snapshot(shared.CTL)
    assert posted["added"] == [SCOPE] and totals(posted["progress"]) == EXPECTED
    replay = writer.publish(shared.CTL, [candidate])
    assert replay["added"] == [] and replay["progress"] == posted["progress"]
    with writer.L.writer(shared.WORK):
        state = shared.snapshot(shared.CTL)
        assert state == before_replay
        event, = [row for line in state["raw"][writer.L.EVENTS].splitlines()
                  if (row := json.loads(line)).get("event") == writer.EVENT and row["slots"] == [SCOPE]]
        assert event["evidence"] == candidate
        assert writer.L.sha(state["raw"][writer.L.INDEX]) == proof["source_before_sha256"][writer.L.INDEX]
    return save("FORMAL_ACCEPTANCE.json", {
        "status": "PASS_MONTH61_33_2012_OFFICIAL", "at": datetime.now(timezone.utc).isoformat(),
        "added": posted["added"], "progress": posted["progress"], "repeat_added": 0,
        "rehearsal": pin(OUT / "independent_rehearsal.json"), "candidate": pin(OUT / "candidate.json"),
        "event": event, "all_keys_independent_arithmetic": False, "effects": False})


if __name__ == "__main__":
    print(main(*sys.argv[1:]))
