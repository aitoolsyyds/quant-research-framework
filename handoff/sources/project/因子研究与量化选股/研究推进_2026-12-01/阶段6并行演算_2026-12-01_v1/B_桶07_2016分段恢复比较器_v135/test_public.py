"""Exercise A117 linkage on frozen public metadata and synthetic worker receipts."""
import copy
from hashlib import sha256
import json
import os
from pathlib import Path
import unittest
from types import ModuleType

from compare_segmented import (
    HERE, B134, A117, RELEASE, ORIG_PID, CARRY, NEW, KEYS, PROD_RSS,
    METER, active_record, prior_kernel, worker_check,
)


class Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        p=B134/'prepare.py'
        ready=json.loads((B134/'CODE_READY.json').read_bytes())
        m=Path(ready['manifest']['path']).read_bytes()
        assert sha256(m).hexdigest()==ready['manifest']['sha256']
        desc=json.loads(m)['members'][p.name]
        raw=p.read_bytes(); assert len(raw)==desc['bytes'] and sha256(raw).hexdigest()==desc['sha256']
        module=ModuleType('_b134_public_reader');module.__file__=str(p)
        exec(compile(raw,str(p),'exec'),vars(module))
        class Reader(module.PublicControls):
            def json(self,path,ref):
                if path in {A117/'execution_contract.json',A117/'recovery_plan.json'}:
                    raw=path.read_bytes()
                    assert len(raw)==ref['bytes'] and sha256(raw).hexdigest()==ref['sha256'] and str(path)==ref['path']
                    self.ledger[path]=ref,json.loads(raw)
                    self.encoded+=len(raw)
                    return self.ledger[path][1]
                return super().json(path,ref)
        cls.ctrl=Reader()
        cls.core,cls.code=prior_kernel()
        cls.ctx,cls.plan,cls.proof=active_record(cls.core,cls.ctrl)
        cls.release=cls.ctx['annual']['release']
        cls.cases={}
        skipped=CARRY
        for n,part in enumerate(cls.plan['ordered_fresh_process_segments'],start=1):
            spec=cls.plan['segment_io'][part]
            meter={k:0 for k in METER}
            meter.update(owned_cache_encoded_bytes=spec['encoded_bytes'],owned_cache_arrow_bytes=100,
                         reference_cache_bytes=cls.plan['read_ceiling']['public_references_per_segment'],
                         peak_rss_bytes=128<<20)
            record=dict(pid=20000+n,part=part,keys=spec['keys'],verified_existing_keys=skipped,
                        controller_release=RELEASE,meter=meter)
            exit=dict(part=part,pid=record['pid'],native_exit=0)
            inv=meter|dict(identity=cls.plan['original_wire_identity'],
                           counts=dict(new_keys=spec['keys'],skipped_existing_keys=skipped))
            cls.cases[part]=(record,exit,inv,skipped)
            skipped+=spec['keys']
        assert skipped==KEYS

    def test_live_public_frozen_binding(self):
        self.assertEqual((self.ctx['summary']['full_keys'],self.ctx['summary']['sample_keys']), (KEYS,1464))
        self.assertEqual(len(self.cases),14)
        self.assertEqual(self.plan['known_prefix_keys'],3538)
        self.assertEqual(sum(r[0]['keys'] for r in self.cases.values()),NEW)
        self.assertTrue(all(str(p).endswith('.json') for p in self.ctrl.ledger))
        self.assertEqual(self.release['runtime_config_sha256'],self.plan['checkpoint_runtime_config']['sha256'])

    def test_fourteen_synthetic_exact_worker_pids(self):
        seen=set()
        for part,(rec,exit,inv,skipped) in self.cases.items():
            seen.add(worker_check(part,rec,exit,inv,self.release,self.plan,skipped))
        self.assertEqual(len(seen),14)
        self.assertNotIn(ORIG_PID,seen)

    def test_reject_wrong_exit_pid_prefix_or_measurement(self):
        part=next(iter(self.cases))
        record,e,inv,n=self.cases[part]
        for exit in [e|dict(native_exit=1),e|dict(pid=record['pid']+1),
                     e|dict(part='H1_01'),e|dict(pid=ORIG_PID)]:
            with self.subTest(exit=exit),self.assertRaises(ValueError):
                worker_check(part,record,exit,inv,self.release,self.plan,n)
        with self.assertRaises(ValueError):
            worker_check(part,record,e,inv,self.release,self.plan,n+1)
        corrupted=copy.deepcopy(record)
        corrupted['meter']['peak_rss_bytes']=PROD_RSS
        with self.assertRaises(ValueError):
            worker_check(part,corrupted,e,inv|dict(peak_rss_bytes=PROD_RSS),self.release,self.plan,n)
        forbidden=copy.deepcopy(record)
        forbidden['meter']['original_quote_opens']=1
        with self.assertRaises(ValueError):
            worker_check(part,forbidden,e,inv|dict(original_quote_opens=1),self.release,self.plan,n)

    def test_prior_kernel_builds_without_any_result_body(self):
        _,v=self.core.engine_for(self.ctx)
        self.assertEqual(v.CAPS,self.core.CAPS)
        self.assertEqual(v.B75_READY,self.ctx['expected']['sha256'])
        self.assertEqual(v.YEARS,(2016,))


if __name__=='__main__':
    r=unittest.main(exit=False,verbosity=2).result
    success=r.wasSuccessful()
    details=dict(pid=os.getpid(),tests=r.testsRun,success=success,read_result_body_files=0,
                 read_expectation_value_files=0,read_market_body_files=0,effects=False)
    if success:
        details['controls']=[r[0] for r in Tests.ctrl.ledger.values()]
        details['public_metadata_bytes']=Tests.ctrl.encoded
        with (HERE/'public_result.json').open('x') as f:json.dump(details,f,ensure_ascii=False,indent=2)
    print(json.dumps({k:v for k,v in details.items() if k!='controls'}),flush=True)
    raise SystemExit(not success)
