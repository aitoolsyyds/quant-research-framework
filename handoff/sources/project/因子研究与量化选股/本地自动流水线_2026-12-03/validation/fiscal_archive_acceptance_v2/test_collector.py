"""Exercise the guarded publication path in an isolated copy of the fiscal ledger."""
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import FunctionType, SimpleNamespace
import unittest

spec=importlib.util.spec_from_file_location("isolated_archive_v2",Path(__file__).with_name("collector.py"))
app=importlib.util.module_from_spec(spec)
spec.loader.exec_module(app)

L=app.v1.ledger
blocked="fiscal162.201204.201205"
good="fiscal162.201206.201207"
why="EXISTING_OUTPUT_REQUIRES_ADOPTION_OR_OWNED_CHECKPOINT"
base_issue=dict(task_id=blocked,code="TASK_NOT_ACCEPTED",detail=why)


class Publication(unittest.TestCase):
    def setUp(self):
        tmp=TemporaryDirectory(prefix="publish-fixture-",dir=app.HERE)
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)
        self.ctl=self.root/"ctl"
        self.work=self.root/"shared"
        self.ctl.mkdir()
        self.work.mkdir()
        identity={k:sha256(k.encode()).hexdigest() for k in (blocked,good)}
        periods={m:400000 for m in L.BASE_PERIODS}
        periods[L.BASE_PERIODS[0]]+=L.BASE_KEYS-sum(periods.values())
        periods.update({"201204":18,"201205":19,"201206":17,"201207":23})
        self.base=dict(bundle={"fixture":True},pilot_pin={"fixture":"original"},
                       pilot={"scope":{"structure_keys":800000}},
                       months={m:{"total_keys":k} for m,k in periods.items()},
                       nodes={m:{"identity":v} for m,v in identity.items()})
        self.fixture=dict(task_id=good,identity=identity[good],sqlite_result_identity="a"*64,structure_keys=40,
                          prespecified_numeric_cases=5832,months={"201206":{"keys":17},"201207":{"keys":23}})
        controls={L.PROGRESS:L.wire({L.AXIS:dict(accepted_keys=L.BASE_KEYS,accepted_periods=list(L.BASE_PERIODS),
                    planned_keys=79327674,planned_periods=192,effects=False),"OTHER_FAMILY":{"keep":True}}),
                  L.EVENTS:(json.dumps(dict(event="real_automatic_fiscal_pilot_root_acceptance",
                              receipt=self.base["pilot_pin"],accepted_keys=800000))+"\n").encode()}
        for n,raw in controls.items():
            (self.ctl/n).write_bytes(raw)
        self.report=dict(states={blocked:"blocked",good:"passed"},verified=[self.fixture],
                         exceptions=[base_issue],archive_validated=True)
        self.entry=dict(path=str(app.V1/"collector.py"))
        self.context=dict(base=self.base,binding={"fixture":True},core=SimpleNamespace(process_identity=lambda _:None))
        adoption=dict(status="ROOT_ADOPTED_FISCAL_ARCHIVE_ACCEPTANCE_V1", stage=app.v1.evidence.STAGE,effects=False,
                      binding=self.context["binding"],collector={"fixture":"manifest"},
                      allowed_outputs=[str(self.ctl/n) for n in L.NAMES])
        def read_control(path,*_):
            if path.name=="delivery_manifest.json":
                return {"code_files":[self.entry]},adoption["collector"]
            return adoption,{}
        knobs=dict(evidence=SimpleNamespace(CTL=self.ctl,STAGE=app.v1.evidence.STAGE,FIRST=app.v1.evidence.FIRST,doc=read_control),
                   previous=SimpleNamespace(WORK=self.work),pin_code=lambda _:None,
                   collect=lambda _ctx,verify_body,existing:(app.isolate(self.report,existing),{}))
        self.run_export=FunctionType(app.export.__code__,app.export.__globals__|knobs)

    def progress(self):
        return json.loads((self.ctl/L.PROGRESS).read_bytes())

    def test_incomplete_pair_never_counts_and_complete_peer_can_publish(self):
        answer=self.run_export(self.context,"fixture")
        self.assertEqual(answer["added"],[good])
        self.assertEqual(answer["incomplete_pairs"],[base_issue|{"state":"blocked","formal_keys_added":0}])
        self.assertFalse(answer["old_nine_logically_accepted"])
        progress=self.progress()
        self.assertEqual(progress[L.AXIS]["accepted_keys"],L.BASE_KEYS+40)
        self.assertEqual(progress[L.AXIS]["accepted_periods"][-2:],["201206","201207"])
        self.assertTrue(progress["OTHER_FAMILY"]["keep"])

    def test_no_independent_success_result_no_credit(self):
        self.report["verified"]=[]
        self.assertEqual(self.run_export(self.context,"fixture")["added"],[])
        self.assertEqual(self.progress()[L.AXIS]["accepted_keys"],L.BASE_KEYS)
        self.assertFalse((self.ctl/L.INDEX).exists())

    def test_same_complete_pair_replayed_does_not_add_keys(self):
        self.assertEqual(self.run_export(self.context,"fixture")["added"],[good])
        before={n:(self.ctl/n).read_bytes() for n in L.NAMES}
        self.assertEqual(self.run_export(self.context,"fixture")["added"],[])
        self.assertEqual(before,{n:(self.ctl/n).read_bytes() for n in L.NAMES})

    def test_existing_credit_or_independent_evidence_failure_not_silenced(self):
        accepted={blocked:{"fixture":True}}
        self.assertEqual(app.isolate(self.report,accepted)["exceptions"],[base_issue])
        altered=base_issue|{"code":"PASSED_EVIDENCE_REJECTED"}
        self.report["exceptions"]=[altered]
        with self.assertRaisesRegex(ValueError,"EXISTING_ACCEPTANCE_NOT_REPRODUCIBLE"):
            self.run_export(self.context,"fixture")
        self.assertFalse((self.ctl/L.INDEX).exists())


if __name__=="__main__":
    print(f"ISOLATED_PID={os.getpid()}",flush=True)
    unittest.main(verbosity=2)
