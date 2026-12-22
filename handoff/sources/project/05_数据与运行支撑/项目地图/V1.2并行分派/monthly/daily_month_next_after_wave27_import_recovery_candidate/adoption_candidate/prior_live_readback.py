"""Re-read the genuinely completed Day01/Month31 pair with the original decoders."""
from hashlib import sha256
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.parents[1] / "daily_month_next_after_wave26_board_recovery/adoption_candidate"
PRIOR = PREVIOUS / "proof.py"
PRIOR_SHA = "f3cb4afe613d73249424b0edc11ac1f766d8550ac839e0b039eaf40061a5146f"
FINAL_SHA = "3f957b8f783cceb0c28e66128b89acfd3b973cbe8cb109fac8f1d390496a3d15"
POST_SHA = "8e822339bec24453a01738e41296a14c27949a652ad26819857b96fcfab81584"
sys.path.insert(0,str(PREVIOUS))
import proof as O


def main():
    assert sha256(PRIOR.read_bytes()).hexdigest() == PRIOR_SHA
    pin, read_pin = O.pin, O.read_pin
    previous = pin(PREVIOUS/"FINAL_READBACK.json")
    final = read_pin(previous)
    formal = read_pin(final["formal_post"])
    formal_wait = read_pin(final["post_wait"])
    native = read_pin(final["native_readback"])
    release = read_pin(final["same_inode_release"])
    parent = read_pin(final["native_wait"])
    result = read_pin(final["native_result"])
    job = Path(final["native_wait"]["path"]).parent
    assert previous["sha256"]==FINAL_SHA and final["formal_post"]["sha256"]==POST_SHA
    assert final["status"]==formal["status"]=="NATIVE_PAIR_FORMAL_READBACK_PASSED"
    assert final["scope"]==formal["scope"]==O.PAIR and final["repeat_added"]==0
    assert parent["source"]==formal_wait["source"]=="ACTUAL_PARENT_WAIT"
    assert O.F.zero(parent["native_exit"]) and O.F.zero(formal_wait["native_exit"])
    assert formal_wait["pid"]==read_pin(formal_wait["launch"])["pid"]
    assert json.loads(Path(formal_wait["stdout"]["path"]).read_text().strip().splitlines()[-1])["formal_post"]==final["formal_post"]
    assert native["original_result"]==release["pair_result"]==final["native_result"]
    assert native["actual_parent_wait"]==release["parent_actual_wait"]==final["native_wait"]
    assert release["source"]=="EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and release["acquired"] is release["closed"] is True
    current = Path(release["path"]).lstat()
    assert (release["device"],release["inode"])==(current.st_dev,current.st_ino)
    events = [json.loads(row) for row in (O.F.CONTROL/O.F.EVENTS).read_bytes().splitlines()]
    positions = [events.index(event) for event in final["formal_events"]]
    assert positions[1]==positions[0]+1 and all(events.count(event)==1 for event in final["formal_events"])
    assert formal["events"]==final["formal_events"]
    O.HERE = HERE
    frozen = read_pin(O.read(O.FROZEN/"READY.json")["first_bucket_plan"])
    month = read_pin(read_pin(result["business"]["month"]["result"])["year_readset"])
    b, = [ref for ref in month["B_payloads"] if Path(ref["path"]).name=="expected_rows.jsonl.gz"]
    code = O.physical_verifier()
    with TemporaryDirectory(dir=HERE,prefix="private-prior-actual-") as local,          O.guard(Path(b["path"]),Path(frozen["qual_npz"]["path"])):
        folder = Path(local)
        approvals = {}
        actual_day = code["verify_daily"](result["business"]["daily"],O.DAY,O.DAY_OWNER,69306,72,
                                          final["same_inode_release"],job,folder)
        actual_month = code["verify_month"](result["business"]["month"],O.MONTH,O.MONTH_OWNER,27267,1464,
                                            final["same_inode_release"],folder)
        O.validate_records(actual_month,actual_day)
        for role, produced, member in (("daily",actual_day,"product"),("month",actual_month,"inventory")):
            accepted = PREVIOUS/"accepted_native_pair"/job.name/(role.upper()+"_CANDIDATE.json")
            receipt = pin(accepted)
            old = read_pin(receipt)
            assert Path(old[member]["path"]).read_bytes()==Path(produced[member]["path"]).read_bytes()
            assert old==produced|{member:old[member]}
            approvals[role] = {"formal_candidate":receipt,"physical_receipt":old[member],"identical_rebuilt_bytes":True,
                               "keys":produced.get("keys",produced.get("formal_keys")),
                               "samples":produced.get("samples",produced.get("independent_samples"))}
    print(json.dumps({"status":"PREVIOUS_REAL_DAY01_MONTH31_PHYSICAL_AND_FORMAL_REPLAY_PASSED",
          "scope":final["scope"],"official_axes":final["counts"],"same_inode_release":final["same_inode_release"],
          "actual_native_parent":final["native_wait"],"actual_formal_parent":final["post_wait"],"formal_final":previous,
          "formal_post":final["formal_post"],"formal_event_occurrences":[1,1],"replayed_actual_physical":approvals,
          "raw_source_body_opens":0,"formal_written":False,"production_lock_opened":False},ensure_ascii=False,indent=2))


if __name__=="__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    main()
