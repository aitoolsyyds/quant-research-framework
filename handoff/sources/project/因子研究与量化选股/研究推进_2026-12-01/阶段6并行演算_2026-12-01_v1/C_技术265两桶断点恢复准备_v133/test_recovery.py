"""Artificial-only receipt, checkpoint and composite readback checks."""
from collections import Counter
from datetime import date, datetime, timezone
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType
from unittest.mock import patch
import json
import os
import unittest

import recover
from plan import HERE, capture, grid

_, spec = capture(HERE/'recovery_plan.json')
code = spec['bindings']['source_code']
raw = Path(code['path']).read_bytes()
assert sha256(raw).hexdigest() == code['sha256']
base = ModuleType('test_c127_math')
base.__file__ = code['path']
exec(compile(raw, code['path'], 'exec'),vars(base))


class Recovery(unittest.TestCase):
    def setUp(self):
        t = TemporaryDirectory(prefix='c133_artificial_')
        self.addCleanup(t.cleanup)
        self.run = Path(t.name).resolve()
        self.old = self.run/'old'
        self.new = self.run/'new'
        self.old.mkdir()
        self.new.mkdir()
        self.bucket = self.new/'bucket_35'
        self.bucket.mkdir()
        self.targets = [dict(native=n, dates=['2020-12-31']) for n in (101, 102)]
        self.catalog = [dict(source_id='TEST', components=['value'])]
        self.keys = sorted(k for target in self.targets for k in grid(target,self.catalog))
        self.bound = dict(targets=self.targets, keys=2, keys_sha256=base.hash_bytes(base.wire(self.keys)))
        self.files = {101:base.put(self.old/'101.native.json.gz', b'artificial-retained'),
                      102:base.put(self.bucket/'102.native.json.gz', b'artificial-new')}

    def commit(self,keys=None,files=None,budget=lambda _:None):
        return recover.publish_commit(base,self.bucket,self.bound,self.files if files is None else files,
                                      self.keys if keys is None else keys,Counter(FINITE=2),[],budget)

    def test_union_and_failure_old_immutable(self):
        reused = (self.old/'101.native.json.gz').read_bytes()
        with self.assertRaisesRegex(ValueError,'EXACT_BUCKET_RECOVERY_UNION'):
            self.commit(keys=[self.keys[0]]*2)
        with self.assertRaisesRegex(ValueError,'EXACT_BUCKET_RECOVERY_UNION'):
            self.commit(files={101:self.files[101]})
        self.assertFalse((self.bucket/'COMMIT.json').exists())
        ref = self.commit()
        payload = json.loads(base.read(ref))
        self.assertEqual(payload['files'],list(self.files.values()))
        self.assertEqual((self.old/'101.native.json.gz').read_bytes(),reused)
        self.assertFalse(list(self.new.rglob('*.pending')))
        self.assertFalse((self.new/'READY.json').exists())

    def test_interrupt_pre_link_and_ready_boundary(self):
        with patch.object(base.os,'link',side_effect=InterruptedError('artificial')):
            with self.assertRaisesRegex(InterruptedError,'artificial'):
                self.commit()
        self.assertTrue((self.bucket/'COMMIT.json.pending').exists())
        self.assertFalse((self.bucket/'COMMIT.json').exists())
        self.assertFalse((self.new/'READY.json').exists())
        with self.assertRaisesRegex(ValueError,'EXACT_FINAL_TWO_BUCKET_CENSUS'):
            recover.publish_ready(base,self.new,[],162108,lambda _:None,{})
        with self.assertRaises(FileExistsError):
            self.commit()
        self.assertFalse((self.bucket/'COMMIT.json').exists())

    def test_complete_commit_never_overwritten(self):
        ref = self.commit()
        first = base.read(ref)
        with self.assertRaises(FileExistsError):
            self.commit()
        self.assertEqual(base.read(ref),first)

    def test_ready_requires_both_distinct_commits(self):
        first = self.commit()
        second_path = self.new/'bucket_44'/'COMMIT.json'
        second_path.parent.mkdir()
        second = base.put(second_path,b'artificial-commit')
        with self.assertRaisesRegex(ValueError,'EXACT_FINAL_TWO_BUCKET_CENSUS'):
            recover.publish_ready(base,self.new,[first,first],162108,lambda _:None,{})
        result = recover.publish_ready(base,self.new,[first,second],162108,lambda _:None,{})
        self.assertEqual(json.loads(base.read(result))['commits'],[first,second])

    def test_budget_includes_references_without_copying(self):
        cap=dict(output_bytes_per_bucket=100, combined_outputs_bytes=250, disk_reserve_bytes=0)
        recover.ensure_room(base,self.new,self.bucket,cap,50,30)
        with self.assertRaisesRegex(ValueError,r'pending_bytes.*30.*bucket_bytes'):
            recover.ensure_room(base,self.new,self.bucket,cap,70,30)
        with self.assertRaisesRegex(ValueError,'RECOVERY_OUTPUT_BUDGET'):
            recover.ensure_room(base,self.new,None,cap,220,30)
        self.assertFalse((self.bucket/'COMMIT.json').exists())

    def test_metered_pin_and_duplicate(self):
        ledger=[]
        self.assertEqual(recover.metered_read(base,self.files[101],ledger,'retained'),b'artificial-retained')
        with self.assertRaisesRegex(ValueError,'ONE_OPEN_PER_PIN'):
            recover.metered_read(base,self.files[101],ledger,'retained')
        with self.assertRaisesRegex(ValueError,'EXACT_INPUT_PAYLOAD_PIN'):
            recover.metered_read(base,self.files[102]|dict(sha256='0'*64),ledger,'candidate')
        self.assertEqual([x['pin_verified'] for x in ledger],[True,False])

    def test_actual_checkpoint_decoder_with_artificial_data(self):
        _, readset = capture(Path(spec['bindings']['readset']['path']))
        ck = base.frozen_module(readset['upstream_code']['checkpoint'],'_artificial_c94')
        bridge = base.frozen_module(readset['upstream_code']['bridge'],'_artificial_c92')
        n=101
        root=self.old/'bucket_35/native_checkpoints'/str(n)
        root.mkdir(parents=True)
        time=datetime(2020,12,31,21,tzinfo=timezone.utc)
        row=dict(native_security_id=n,date=date(2020,12,30),source_namespace_id=1,source_row_id=329,
                 original_row_group=1,original_row_offset=9,field_issue_mask=0,
                 assumed_available_at=time,published_at=None,available_at=None)
        for f in ck.FIELDS:
            row[f] = -0.0 if f=='volume' else (None if f=='open' else 5.0)
            row[f+'_purpose_quality_ready']=True
            row[f+'_domain_ready']=None if row[f] is None else True
        parent=dict(release='synthetic')
        ck.save(root,{n:[row]},parent)
        item=dict(native=n,checkpoint_manifest=base.pin(root/'window_manifest.json'),
                  checkpoint_body=base.pin(root/'window.parquet'))
        ledger=[]
        with patch.object(recover,'RUN',self.old):
            got=recover.old_checkpoint(base,ck,item,parent,ledger)
            with self.assertRaisesRegex(ValueError,'OWNED_35_CHECKPOINT_IDENTITY'):
                recover.old_checkpoint(base,ck,item,{},[])
        self.assertEqual(ck.row_digest(got),ck.row_digest([row]))
        obs,opens=bridge.cache_rows(got,n,('2020-12-29','2020-12-31'),object(),origin='ARTIFICIAL')
        self.assertEqual(next(iter(obs.values()))['locator'],'SYNTHETIC_A61:P:1:9:329')
        self.assertEqual(list(opens.values()),[None])
        self.assertEqual([x['category'] for x in ledger],['owned_35_checkpoint_control','owned_35_checkpoint_body'])

    def test_occurrences_preserved_by_frozen_codec(self):
        row=dict(dependency_locators=['a','b','b','a','d'],raw=-0.0)
        blob,canonical=base.encode_rows([row])
        self.assertEqual(list(base.decode_rows(blob)),[row])
        self.assertEqual(canonical,sha256(base.wire(row)+b'\n').hexdigest())


if __name__=='__main__':
    print(f'C133_PUBLIC_TEST pid={os.getpid()}',flush=True)
    unittest.main(verbosity=2)
