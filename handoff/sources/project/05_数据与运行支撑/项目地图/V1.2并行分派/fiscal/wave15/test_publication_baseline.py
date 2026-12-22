"""Exercise real Wave14 source bytes and reject freshly rehashed negative inputs."""
from copy import deepcopy
import json
from pathlib import Path
import unittest

import fiscal_wave15_readback as readback
import publication_baseline as guard
from wave15_admission import OFFICIAL_APPENDS,PREVIOUS,previous

HOME=Path(__file__).resolve().parent
FIXTURES=HOME/"fixtures/wave14"


def wire_line(doc):
    return (json.dumps(doc,ensure_ascii=False,sort_keys=True)+"\n").encode()


def rehash(meta,raw):
    meta=deepcopy(meta)
    for name,body in raw.items():
        meta["fiscal_transaction_files"][name].update(bytes=len(body),sha256=guard.digest(body))
    meta["fiscal_index"]=meta["fiscal_transaction_files"][guard.INDEX]
    return meta


class TestOriginalPublicationBaseline(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.route=previous()
        a=cls.route.A
        admission=a.read(PREVIOUS/"run-001/admission.json")
        cls.meta=admission["readback"]
        cls.closed=a.read(PREVIOUS/"run-001/final_live_readback.json")
        cls.wait=a.read(PREVIOUS/"moderator_native_handoff_1557/WAIT.json")
        cls.begin={name:(FIXTURES/"admission"/name).read_bytes() for name in guard.NAMES}
        cls.end={name:(FIXTURES/"close"/name).read_bytes() for name in guard.NAMES}
        cls.kwargs={"started":admission["at"],"ended":cls.wait["at"],"releases":OFFICIAL_APPENDS}

    def prove(self,closing_meta,closing):
        return guard.prove(self.meta,closing_meta,self.begin,closing,**self.kwargs)

    def mutate(self,raw,reason):
        with self.assertRaisesRegex(guard.UnprovedBaseline,"^"+reason+"$"):
            self.prove(rehash(self.closed,raw),raw)

    def test_real_original_append_and_frozen_output_readback(self):
        self.assertEqual(self.wait["native_exit"],1)
        self.assertFalse((PREVIOUS/"VERIFICATION.json").exists())
        self.assertNotEqual(self.meta,self.closed)
        proof=self.prove(self.closed,self.end)
        self.assertEqual([r["event"] for r in proof["accepted_transactions"]],[guard.TECH_EVENT])
        self.assertEqual(proof["accepted_transactions"][0]["scope"],guard.TECH_SCOPE)
        # Use the candidate readback function through the same entry contract and the actual prior artifacts.
        actual=readback.verify_completed(self.route.R,proof)
        self.assertEqual(actual["keys"],765450)
        self.assertEqual(len(actual["payload_pins"]),896)
        self.assertEqual(actual["prespecified_samples"],5832)
        self.assertEqual(actual["prespecified_differences"],0)

    def test_exact_baseline_needs_no_append(self):
        self.assertEqual(self.prove(self.meta,self.begin)["accepted_transactions"],[])

    def test_real_later_daily_append(self):
        folder=HOME/"fixtures/daily56"
        before,after=({name:(folder/tag/name).read_bytes() for name in guard.NAMES}
                      for tag in ("admission","close"))
        a,b=(json.loads((folder/(tag+"_meta.json")).read_bytes()) for tag in ("admission","close"))
        proof=guard.prove(a,b,before,after,releases=OFFICIAL_APPENDS,
                          started="2026-12-08T06:00:00+00:00",ended="2026-12-08T06:01:00+00:00")
        self.assertEqual([p["event"] for p in proof["accepted_transactions"]],[guard.DAILY_EVENT])
        self.assertEqual(proof["accepted_transactions"][0]["scope"],"other39-daily6.56.2023")

    def test_fiscal_axis_edit_rejected(self):
        changed=json.loads(self.end[guard.PROGRESS])
        changed["FISCAL162_formal_axis_current"]["accepted_keys"]+=1
        self.mutate(self.end|{guard.PROGRESS:self.route.L.wire(changed)},"FISCAL_PROGRESS_CHANGED")

    def test_fiscal_index_edit_rejected(self):
        index=json.loads(self.end[guard.INDEX])
        index["updated_at"]="2026-12-08T05:20:00+00:00"
        raw=self.end|{guard.INDEX:self.route.L.wire(index)}
        changed=rehash(self.closed,raw)
        with self.assertRaisesRegex(guard.UnprovedBaseline,"^FISCAL_READBACK_CHANGED$"):
            self.prove(changed,raw)

    def test_broken_event_prefix_rejected(self):
        claimed=self.end[guard.EVENTS].replace(b'"stage"',b'"STAGE"',1)
        self.mutate(self.end|{guard.EVENTS:claimed},"OFFICIAL_EVENT_PREFIX_CHANGED")

    def test_wrong_other_progress_with_real_event_rejected(self):
        changed=json.loads(self.end[guard.PROGRESS])
        changed["MONTH61_formal_axis_current"]["accepted_keys"]+=1
        self.mutate(self.end|{guard.PROGRESS:self.route.L.wire(changed)},"UNEXPLAINED_OFFICIAL_FILE_CHANGE")

    def test_unknown_append_rejected(self):
        unknown={"event":"UNVERIFIED_SUPPLEMENT","at":self.wait["at"],"effects":False}
        self.mutate(self.end|{guard.EVENTS:self.end[guard.EVENTS]+wire_line(unknown)},"UNREGISTERED_OFFICIAL_EVENT")

    def test_same_fiscal_event_injection_rejected(self):
        event=next(row for line in self.begin[guard.EVENTS].splitlines()
                   if (row:=json.loads(line)).get("event")==self.route.L.EVENT)
        event["at"]=self.wait["at"]
        self.mutate(self.end|{guard.EVENTS:self.end[guard.EVENTS]+wire_line(event)},"UNREGISTERED_OFFICIAL_EVENT")

    def test_known_event_with_wrong_evidence_rejected(self):
        event=json.loads(self.end[guard.EVENTS][len(self.begin[guard.EVENTS]):])
        event["record"]["intake"]["sha256"]="f"*64
        self.mutate(self.end|{guard.EVENTS:self.begin[guard.EVENTS]+wire_line(event)},"PRICE265_EVIDENCE_NOT_FORMALLY_POSTED")

    def test_frozen_task_identity_change_rejected(self):
        with self.assertRaisesRegex(guard.UnprovedBaseline,"^FISCAL_READBACK_CHANGED$"):
            self.prove(self.closed|{"task_identity":"different"},self.end)


if __name__=="__main__":
    unittest.main(verbosity=2)
