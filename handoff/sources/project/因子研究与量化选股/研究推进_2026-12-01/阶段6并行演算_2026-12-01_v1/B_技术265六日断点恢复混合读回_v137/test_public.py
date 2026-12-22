"""Exercise public authority and real codec behavior on a synthetic old/new directory pair."""
from collections import Counter
from copy import deepcopy
from datetime import date
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
from types import ModuleType
import unittest

from audit_mixed import HERE,CAP,common,load_base,map_pins,mixed_function,pin

OUT=HERE/'public_test_result.json'


class Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.base,policy=load_base()
        cls.ledger=[]
        cls.old_ref,cls.plan,cls.prepared=common(cls.base,policy,cls.ledger)
        public=json.loads(Path(cls.base.READSET['path']).read_bytes())
        ck=public['upstream_code']['checkpoint']
        src=Path(ck['path']);raw=src.read_bytes()
        assert pin(src,raw)==ck
        checkpoint=ModuleType('_b137_artificial_checkpoint');checkpoint.__file__=str(src)
        exec(compile(raw,str(src),'exec'),vars(checkpoint))
        cls.checkpoint=checkpoint
        cls.mixed=staticmethod(mixed_function(cls.base))
        cls.read=cls.base.read
        cls.records=[]

    def one_fixture(self,root):
        old=root/'synthetic_old';new=root/'synthetic_new'
        old_bucket=old/'bucket_35';new_bucket=new/'bucket_35'
        old_bucket.mkdir(parents=True);new_bucket.mkdir(parents=True)
        natives=(110115,110179)
        catalog,bounds,schedule,dates,positions,clocks,_=self.prepared
        day='2020-12-31'; ap=schedule[day]
        targets=[dict(native=n,start=day,end=day,dates=[day]) for n in natives]
        union=sorted(k for n in natives for k in self.base.grid(n,[day],catalog))
        bound=dict(bucket=35,targets=targets,parts=[],keys=len(union),keys_sha256=self.base.digest(union))
        items=[]; index=[]; kept={}; missing={}; states=Counter()
        binding=dict(release=self.old_ref,readset=self.base.READSET,bucket=35,inputs=[])
        def make_file(path,b):
            path.write_bytes(b)
            return pin(path,b)
        for step,n in enumerate(natives):
            out=old_bucket if not step else new_bucket
            ck=old_bucket/f'native_checkpoints/{n}';ck.mkdir(parents=True)
            item=dict(native_security_id=n,date=date.fromisoformat(day),source_namespace_id=1,
                source_row_id=700+step,original_row_group=0,original_row_offset=step,
                assumed_available_at=clocks[day],published_at=None,available_at=None,field_issue_mask=0)
            for f in self.base.verify_checkpoint.__globals__['FIELDS']:
                item[f]=11.+step
                item[f+'_purpose_quality_ready']=item[f+'_domain_ready']=True
            rec=self.checkpoint.save(ck,{n:[item]},binding)
            m=pin(ck/'window_manifest.json',(ck/'window_manifest.json').read_bytes())
            index.append(dict(native=n,manifest=m,body=rec['parquet']))
            file=out/f'{n}.native.json.gz'
            leaf=f'B54_REAL:P:0:{step}:{700+step}:close'
            coded=[]; digest=sha256()
            for _,sid,src,comp in sorted(self.base.grid(n,[day],catalog)):
                s=catalog[src];kind=s.get('raw_kind',s.get('scalar_kinds'))
                kind=kind[comp] if isinstance(kind,dict) else kind
                v=dict(period_id=day,observation_endpoint=day,origin='REAL',history_profile=self.base.PROFILE,
                    input_frequency='daily',score_frequency='daily_observation',native_security_id=n,security_id=sid,
                    actual_available_at=None,actual_published_at=None,score=None,signal_available_at=ap['score_at'],
                    qualification_asof_at=ap['qualification_asof_at'],source_id=src,component_id=comp,
                    scalar_kind='float64' if kind=='float' else kind,parameters=s['parameters'],route_id=s['route_id'],
                    source_version=s['source_version'],project_version=s['project_version'],status='SOURCE_NULL',
                    raw=None,reason_codes=['SYNTHETIC_MISSING_HISTORY'],latest_input_available_at=None,dependency_locators=[])
                seed=s.get('prefix_seed_date')
                if seed:
                    v.update(seed_identity=dict(seed_date=seed,seed_index=0),prefix_bars=positions[day]-positions[seed]+1)
                if src=='TALIB::SMA':
                    v.update(latest_input_available_at=clocks[day].isoformat(),dependency_locators=[leaf,leaf])
                states[v['status']]+=1
                digest.update(self.base.wire(v)+b'\n')
                coded.append(v|dict(dependency_locators=[[0,1],[0,1]] if src=='TALIB::SMA' else []))
            blob=gzip.compress(self.base.wire(dict(codec='C125_ORDERED_ATOM_RUNS_V1',atoms=[leaf],rows=coded)),mtime=0)
            result_pin=make_file(file,blob)
            items.append(result_pin|dict(canonical_sha256=digest.hexdigest(),keys=316))
            payload=dict(checkpoint_manifest=m,checkpoint_body=rec['parquet']|dict(path=str(ck/'window.parquet')))
            (kept if not step else missing)[n]=payload|dict(contents=result_pin if not step else None)
        commit=dict(keys=len(union),states=dict(states),files=items,role=self.base.PROFILE,
                    keys_sha256=bound['keys_sha256'],cache_objects=[])
        full_index=[dict(native=n,manifest=entry['manifest'],body=(kept|missing)[n]['checkpoint_body'])
                    for n,entry in zip(natives,index)]
        ticket=dict(bucket=35,result_members=items,checkpoint_members=full_index,
                    encoded_body_bytes=sum(p['bytes'] for p in items)+sum(p['body']['bytes'] for p in index))
        prepared=(catalog,{35:bound},schedule,dates,positions,clocks,{(35,110115,day)})
        return ticket,commit,index,bound,old,new,kept,missing,prepared

    def test_public_exact_recovery_controls_and_sample_union(self):
        self.assertEqual((len(self.plan['retained']),len(self.plan['missing'])),(63,11))
        self.assertEqual(self.plan['key_census']['total'],162108)
        self.assertEqual(len(self.prepared[-1])*3,72)
        self.assertEqual(CAP['bucket'],320<<20)

    def test_mixed_fixture_full_ordered_rows_and_locator_repeats(self):
        with TemporaryDirectory(prefix='synthetic_mixed_',dir=HERE) as tmp:
            t,c,i,b,o,n,k,m,p=self.one_fixture(Path(tmp))
            pop=map_pins(self.base,t,c,i,b,o,n,k,m)
            ledger=[]
            r=self.mixed(t,n,dict(prebound={35:(c,*pop)},producer_release=self.old_ref),p,ledger)
            self.assertEqual((r['keys'],r['sample_count'],r['duplicate_locator_occurrences']),(632,3,2))
            self.assertTrue(r['passed'])
            self.assertEqual(len(ledger),6)
            self.assertEqual(len({x['path'] for x in ledger}),6)
            self.assertTrue(all(x['verified'] for x in ledger))
            self.assertEqual(Counter(Path(x['path']).is_relative_to(o) for x in ledger),{True:5,False:1})
            self.records.append(dict(keys=632,exact_sample_keys=3,ordered_duplicate_locators=2,synthetic_reads=len(ledger)))

    def test_wrong_scope_drift_duplicate_and_budget_refused_before_open(self):
        with TemporaryDirectory(prefix='synthetic_mutation_',dir=HERE) as tmp:
            t,c,i,b,o,n,k,m,_=self.one_fixture(Path(tmp))
            bad=deepcopy(c)
            bad['files'][0]['path']=str(n/'bucket_35'/Path(c['files'][0]['path']).name)
            with self.assertRaisesRegex(ValueError,'PATH_ESCAPE'):
                map_pins(self.base,t|dict(result_members=bad['files']),bad,i,b,o,n,k,m)
            with self.assertRaisesRegex(ValueError,'EXACT_COMPLETE_SIGNED'):
                map_pins(self.base,t,c,i+[i[0]],b,o,n,k,m)
            bad=deepcopy(c);bad['files'][0]['sha256']='1'*64
            with self.assertRaisesRegex(ValueError,'UNCHANGED_C127_MEMBER_PIN'):
                map_pins(self.base,t|dict(result_members=bad['files']),bad,i,b,o,n,k,m)
            with self.assertRaisesRegex(ValueError,'PREOPEN_ENCODED'):
                map_pins(self.base,t|dict(encoded_body_bytes=t['encoded_body_bytes']-1),c,i,b,o,n,k,m)
            bad=deepcopy(i);bad[0]['manifest']['path']=str(n/'bucket_35/native_checkpoints/110115/window_manifest.json')
            with self.assertRaisesRegex(ValueError,'PATH_ESCAPE'):
                map_pins(self.base,t,c,bad,b,o,n,k,m)


if __name__=='__main__':
    r=unittest.main(exit=False,verbosity=2).result
    result=dict(pid=os.getpid(),tests=r.testsRun,success=r.wasSuccessful(),effects=False,
        real_result_or_checkpoint_body_reads=0,raw_market_or_prepared_body_reads=0)
    if r.wasSuccessful():
        result.update(public_pinned_metadata_reads=Tests.ledger,synthetic=Tests.records)
        with OUT.open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2)
    print(json.dumps({k:v for k,v in result.items() if k!='public_pinned_metadata_reads'}),flush=True)
    raise SystemExit(not r.wasSuccessful())
