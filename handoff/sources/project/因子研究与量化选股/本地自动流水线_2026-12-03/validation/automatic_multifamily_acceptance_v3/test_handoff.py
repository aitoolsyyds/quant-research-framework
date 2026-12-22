"""Use the real export CLI and three-file recovery on isolated fixture files."""
from contextlib import ExitStack, closing, redirect_stdout
import importlib.util
import io
from copy import deepcopy
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import collector as revision

base=revision.base
obs=sys.modules["observations"]
# Reuse the frozen v2 fixture builder without rerunning its tests or reading live state.
spec=importlib.util.spec_from_file_location("_v2_fixtures",revision.V2/"test_collector.py")
fixtures=importlib.util.module_from_spec(spec)
previous=sys.modules["collector"]
try:
    sys.modules["collector"]=base
    spec.loader.exec_module(fixtures)
finally:
    sys.modules["collector"]=previous


class Handoff(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.loaded=obs.load()

    def setUp(self):
        scratch=TemporaryDirectory(prefix="handoff-fixture-",dir=revision.HERE)
        self.addCleanup(scratch.cleanup)
        self.root=Path(scratch.name)
        self.ctl=self.root/"ctl"
        self.ctl.mkdir()
        self.work=self.root/"shared_writer"
        self.ctx=self.loaded|{"cache":obs.Cache(),"root":self.root,
                              "core":SimpleNamespace(process_identity=lambda _: None)}
        fixtures.Checks.old_fixture(self)
        self.authority_path=self.ctl/"自动多家族阶段验收收集器采用_v3.json"
        entry=self.ctl/"native_root_witness.json"
        self.terminal_path=self.ctl/"terminal.json"
        self.argv=[str(revision.PIPE.parent.parent/".venv-qlib/bin/python"),"-B","-u",
                   str(revision.LEGACY/"collector.py"),"follow","--adoption-sha256",revision.OLD_ADOPTION_SHA,
                   "--interval","30","--timeout","14400"]
        self.data=dict(schema_version=1,status="ROOT_OBSERVED_EXISTING_COLLECTOR_PTY_TERMINAL",
            scope_bundle=self.ctx["base"]["bundle"],collector_adoption_sha256=revision.OLD_ADOPTION_SHA,
            launch=dict(pid=11223,pgid=11223,session=8888,start_identity="f"*64,start_observation="ORIGINAL_LIVE_PID",
                        chunk="ab12cd",argv=self.argv,cwd=str(revision.PIPE.parent.parent)),
            terminal=dict(pid=11223,session=8888,native_exit=0,chunk="aabbcc"),
            superseded=dict(session=3668,pid=55879,native_exit=None,status="NATIVE_HANDLE_LOST_EXIT_UNKNOWN"))
        self.entry=entry
        self.live_fixture=self.root/"observed_replacement_live.json"
        self.live_pin=fixtures.put(self.live_fixture,dict(self.data["launch"],
            status="REPLACEMENT_COLLECTOR_OBSERVED_LIVE_NO_TERMINAL_CLAIM"))
        self.data["observed_launch"]=self.live_pin
        self.manifest_fixture=self.root/"candidate"
        self.manifest_fixture.mkdir()
        self.manifest=fixtures.put(self.manifest_fixture/"delivery_manifest.json",{"code_files":[]})
        self.stack=ExitStack()
        self.addCleanup(self.stack.close)
        for key,value in (("CTL",self.ctl),("WORK",self.work),("ADOPTION",self.authority_path),("HERE",self.manifest_fixture),
                          ("REPLACEMENT",self.live_fixture),("REPLACEMENT_SHA",self.live_pin["sha256"])):
            self.stack.enter_context(patch.object(revision,key,value))
        self.stack.callback(revision.install)
        self.stack.enter_context(patch.object(base,"load",return_value=self.ctx))
        self.record=fixtures.make_record(self.ctx,obs.FISCAL)
        self.collect=self.stack.enter_context(patch.object(base,"collect",return_value=dict(old_nine_passed=True,
            states={obs.FISCAL:"passed"},failures=[],records=[self.record],paused=False)))
        self.adopt()

    def adopt(self, **override):
        root_native=fixtures.put(self.entry,self.data)
        terminal=fixtures.put(self.terminal_path,dict(status="V1_COLLECTOR_NATURALLY_TERMINAL",native_exit=0,
            verified=9,pending=0,scope_bundle=self.ctx["base"]["bundle"],native_witness=root_native))
        data=dict(schema_version=2,status="ROOT_ADOPTED_AUTOMATIC_MULTIFAMILY_EXPORT",stage=obs.STAGE,
            efficacy_authorized=False,selection=base.scope(self.ctx),collector=self.manifest,shared_work=str(self.work),
            allowed_outputs=[str(self.ctl/n) for n in base.ledger.NAMES],legacy_nine_terminal=terminal)
        self.pin=fixtures.put(self.authority_path,data|override)

    def run_export(self):
        with redirect_stdout(io.StringIO()) as stream:
            code=revision.main(["export","--adoption-sha256",self.pin["sha256"]])
        return code,json.loads(stream.getvalue())

    def test_export_and_duplicate_authorization_native_witness(self):
        rc,event=self.run_export()
        self.assertEqual(rc,0)
        self.assertEqual(event["added"],[obs.FISCAL])
        self.assertEqual(self.run_export()[1]["added"],[])
        data=base.projection(self.ctl,self.ctx)
        self.assertEqual(set(data["records"]),{obs.FISCAL})
        self.assertTrue(data["old_nine_exported"])

    def test_export_holds_when_original_or_new_collector_is_alive(self):
        for active in (11223,55879):
            self.ctx["core"].process_identity=lambda pid: (pid,"a"*64) if pid==active else None
            rc,err=self.run_export()
            self.assertEqual(rc,2)
            self.assertIn("PID_STILL_PRESENT",err["reason"])
        self.assertFalse(self.work.exists())
        self.collect.assert_not_called()

    def test_terminal_unknown_bool_nonzero_or_wrong_session_rejected(self):
        original=self.data["terminal"].copy()
        for change in ({"native_exit":None},{"native_exit":False},{"native_exit":1},{"session":3668},{"pid":9}):
            self.data["terminal"]=original|change
            self.adopt()
            rc,err=self.run_export()
            self.assertEqual(rc,2)
            self.assertIn("NATIVE_COLLECTOR_REAL_SESSION_AND_EXIT",err["reason"])

    def test_lost_handle_cannot_be_relabelled_as_exit_zero(self):
        self.data["superseded"]["native_exit"]=0
        self.adopt()
        rc,err=self.run_export()
        self.assertEqual(rc,2)
        self.assertIn("LOST_COLLECTOR_EXIT_MUST_REMAIN_UNKNOWN",err["reason"])

    def test_terminal_version_path_and_command_are_fixed(self):
        self.data["scope_bundle"]=dict(sha256="0"*64)
        self.adopt()
        self.assertIn("NATIVE_TERMINAL_WITNESS_SCOPE",self.run_export()[1]["reason"])
        self.data["scope_bundle"]=self.ctx["base"]["bundle"]
        self.data["launch"]["argv"]=self.argv[:-1]+["999999"]
        self.adopt()
        self.assertIn("NATIVE_V1_COLLECTOR_BOUNDED_FOLLOW",self.run_export()[1]["reason"])
        self.data["launch"]["argv"]=self.argv
        self.entry=self.root/"outside_ctl.json"
        self.adopt()
        self.assertIn("NATIVE_TERMINAL_WITNESS_PATH",self.run_export()[1]["reason"])

    def test_missing_old_nine_success_cannot_write(self):
        report=self.collect.return_value|{"old_nine_passed":False}
        self.collect.return_value=report
        before={n:(self.ctl/n).read_bytes() for n in base.ledger.NAMES}
        rc,err=self.run_export()
        self.assertEqual(rc,2)
        self.assertIn("PREVIOUS_NINE_NOT_ALL_PASSED",err["reason"])
        self.assertEqual(before,{n:(self.ctl/n).read_bytes() for n in base.ledger.NAMES})

    def test_export_crash_after_each_actual_official_replace(self):
        original=os.replace
        for target in base.ledger.NAMES:
            with self.subTest(target=target):
                fixtures.Checks.old_fixture(self)
                failed=[]
                def replace(src,dst):
                    original(src,dst)
                    if Path(dst)==self.ctl/target:
                        failed.append(target)
                        raise OSError("fixture sudden interruption after replace")
                with patch.object(base.ledger.os,"replace",side_effect=replace):
                    rc,err=self.run_export()
                self.assertEqual(rc,2)
                self.assertIn("fixture sudden interruption",err["reason"])
                self.assertEqual(failed,[target])
                self.assertTrue((self.work/"active.json").is_file())
                rc,event=self.run_export()
                self.assertEqual(rc,0)
                self.assertEqual(event["recovered"],[obs.FISCAL])
                self.assertEqual(event["added"],[])
                self.assertEqual(set(base.projection(self.ctl,self.ctx)["records"]),{obs.FISCAL})

    def test_normal_scheduler_restart_keeps_checkpoint_receipt_identity(self):
        core=self.loaded["core"]
        root=self.root/"state"
        root.mkdir()
        out=self.root/"payload"
        item=deepcopy(self.loaded["nodes"][obs.FISCAL])
        item["task"]["outputs"]=[str(out)]
        item["task"]["inputs"]=[]
        item["task"]["dependencies"]=[]
        item["compute"]["pins"]=[]
        item["check"]["pins"]=[]
        report=fixtures.put(out/"complete.json",{"status":"fixture"})
        def count(mode,n):
            return dict(mode=mode,checked=n,expected=n,differences=0)
        receipt=root/"attempts"/obs.FISCAL/"check-001"/"receipt.json"
        fixtures.put(receipt,dict(schema_version=1,task_id=obs.FISCAL,task_identity=item["identity"],
            status="passed",complete=True,scope=dict(stage=obs.STAGE,family="FISCAL162",efficacy_authorized=False),
            comparison=dict(mode="exact",passed=True),limitations=["fixture"],
            observed=dict(counts=dict(structure=count("full",739368),numeric=count("prespecified_sample",5832)),
                          versions={"fixture":1},pins=[report]),artifacts=[report]))
        fingerprint=core.checked_receipt(receipt,item)
        plan={obs.FISCAL:item}
        with closing(core.state.connect(root,create=True)) as db, patch.object(core,"group_rss",return_value={}):
            core.state.register(db,plan)
            core.state.update(db,obs.FISCAL,"pending",None,phase="check",calculated=1)
            attempt,_=core.state.claim(db,obs.FISCAL,"check","checkpoint",core.digest(item["task"]["check_command"]))
            self.assertEqual(attempt,1)
            core.state.update(db,obs.FISCAL,"passed",None,result_identity=fingerprint,receipt=str(receipt))
            for resume in (False,True):
                core.initial_state(db,plan,root,resume)
                state=core.state.records(db)[obs.FISCAL]
                self.assertEqual((state["state"],state["phase"],state["check_attempts"],state["result_identity"]),
                                 ("passed","check",1,fingerprint))

    def test_start_fingerprint_must_match_real_live_observation(self):
        for identity in (None,"a"*64):
            self.data["launch"]["start_identity"]=identity
            self.adopt()
            self.assertIn("NATIVE_COLLECTOR_LAUNCH_WITNESS_DRIFT",self.run_export()[1]["reason"])

    def test_observed_relative_script_and_framework_argv_matches(self):
        captured=json.loads((Path(__file__).resolve().parent/"observed_replacement_live.json").read_bytes())
        revision.check_old_argv(captured["argv"],captured["cwd"],revision.OLD_ADOPTION_SHA)



if __name__=="__main__":
    result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Handoff))
    print(json.dumps(dict(pid=os.getpid(),checks=result.testsRun,failures=len(result.failures),
                          errors=len(result.errors),official_writes=0)))
    raise SystemExit(not result.wasSuccessful())
