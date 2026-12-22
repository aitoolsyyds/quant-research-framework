"""Check the parameterized bridge against two disjoint synthetic wave indices."""
from copy import deepcopy
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import sys

import wave_handoff as g

ROOT=g.HERE
READ_ONLY_HEAD=ROOT/'b05_b06_2010_2025/PUBLIC_SCOPE_READY.json'
OLD=ROOT.parent/'B_月度61桶03与04比较交接_v119/axis_receipt_32_years.json'

def main():
    denied=[]
    def audit(event,args):
        if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
            p=Path(os.fsdecode(args[0]))
            if p.suffix in {'.parquet','.gz','.zip','.npz','.arrow'} or p.name in {
                'production_result.json','comparison_ticket.json','commit.json'}:
                denied.append(str(p))
                raise AssertionError('NO_ACTUAL_PAYLOAD_OR_TICKET')
    sys.addaudithook(audit)
    m=g.original()
    checks=[]
    def check(name,value):
        assert value,name
        checks.append(name)
    def rejected(name,call,reason):
        try: call()
        except ValueError as e: check(name,reason in str(e))
        else: raise AssertionError(name)
    base=json.loads(READ_ONLY_HEAD.read_bytes())
    old=json.loads(OLD.read_bytes())
    old_wave=base|dict(buckets=[dict(bucket=b,annual=[{k:r[k] for k in ('year','full_keys','full_sha','sample_keys','sample_sha')}
                 for r in old['annual'] if r['bucket']==b]) for b in (3,4)])
    with TemporaryDirectory(dir=ROOT,prefix='public_fixtures_') as tmp:
        box=Path(tmp)
        g.NUM=box
        g.CTL=box/'artificial_controller'
        g.CTL.mkdir()
        g.B101=box/'artificial_b101'
        g.B101.mkdir()
        produce=box/'artificial_producer'
        produce.mkdir()
        code=produce/'wave_run.py'
        data=b'# Synthetic control fixture. Never executed.\n'
        code.write_bytes(data)
        code_ref=m.atomic(produce/'code_manifest.json',dict(files=[m.pin(code,data)]))
        (produce/'waves').mkdir()
        executable=Path(g.__file__).resolve()
        exe=m.pin(executable,executable.read_bytes())
        def scenario(public,buckets,tag):
            name=f'unit_b{tag}_2010_2025'
            archive=f'archive_b{tag}'
            plan_owner=produce/'waves'/name
            plan_owner.mkdir()
            authored=box/'independent'/name
            authored.mkdir(parents=True)
            oracle={}
            ready={}
            plans=[]
            rows=[]
            refs=[]
            ready_public=[]
            for b in buckets:
                bucket=next(a for a in public['buckets'] if a['bucket']==b)
                owner=g.B101/f'wave_{name}'/f'bucket_{b:02}'
                owner.mkdir(parents=True)
                expected_years={}
                for a in bucket['annual']:
                    y=a['year']
                    token=f'{b:02}_{y}'
                    plan=m.atomic(plan_owner/f'bucket{token}_plan.json',
                        dict(scope='artificial producer plan',bucket=b,year=y))
                    plans.append(plan)
                    rows.append(dict(bucket=b,year=y,job_id=token,expected_keys=a['full_keys'],
                          expected_key_sha256=a['full_sha'],oracle_anchor_count=a['sample_keys'],
                          oracle_anchor_sha256=a['sample_sha'],route='D74_BASE_A92',overlay_keys=0,
                          release_template=dict(batch_plan=plan)))
                    ref=m.atomic(g.CTL/f'artificial_{token}_release.json',dict(bucket=b,year=y))
                    refs.append(ref|dict(bucket=b,year=y,keys=a['full_keys']))
                    expected_years[str(y)]=dict(full_keys=a['full_keys'],full_key_sha256=a['full_sha'],
                          sample_keys=a['sample_keys'],sample_keys_sha256=a['sample_sha'])
                ep=owner/'EXPECTED_READY.json'
                ready[str(b)]=m.atomic(ep,dict(status='EXPECTED_READY',bucket=b,effects=False,
                     original_source_opens=0,production_result_opens=0,years=expected_years))
                ready_public.append(bucket|dict(expected_ready_path=str(ep)))
            indep=m.atomic(authored/'PUBLIC_SCOPE_READY.json',public|dict(buckets=ready_public))
            keys=sum(r['expected_keys'] for r in rows)
            samples=sum(r['oracle_anchor_count'] for r in rows)
            config=m.atomic(plan_owner/'public_config.json',dict(name=name))
            wave=m.atomic(plan_owner/'wave_plan.json',dict(status='A101_METADATA_ONLY_UNRELEASED',wave_id=name,
                    A97_schedule_sha256=g.SCHEDULE,config=config,buckets=buckets,years=list(range(2010,2026)),
                    prepared_body_opens=0,factor_effect_calls=0,ordered_jobs=rows,expected_keys=keys,
                    oracle_sample_keys=samples))
            mf=m.atomic(plan_owner/'plan_manifest.json',dict(status='A104_WAVE_PLANNED_METADATA_ONLY',
                        plan=wave,keys=keys,independent_samples=samples,jobs=32,files=[*plans,wave,config]))
            policy=dict(status='MONTH61_EXACT_BASE_WAVE_CONTROL_V1',effects=False,
              caps=dict(encoded=2**25,arrow=2**28,control=2**26,rss=2**30,output=2**26),
              threads=2,max_parallel_comparators=1,disk_reserve=8*2**30,production_parallel=2,
              buckets=buckets,years=list(range(2010,2026)),wave_id=name,archive=archive,
              production_code=code_ref,production_plan=wave,production_plan_manifest=mf,
              production_config=config,public_scope=indep,expected_ready=ready)
            pol=m.atomic(g.CTL/f'policy_{tag}.json',policy)
            idx=dict(status='A101_EXACT_WAVE_JOBS_RELEASED',wave_contract='A104_EXACT_MONTH61_WAVE_V1',
                 effect_authorized=False,baseline_A92_unchanged=True,max_parallel_processes=2,archive=archive,
                 comparison=dict(mode='SERIAL_AFTER_COMPLETE_YEAR',max_parallel=1,efficacy=False,
                     comparator=exe,wave_policy=pol,automatic_numeric_comparison_authorized=True),
                 A104_manifest=code_ref,wave_plan=wave,wave_plan_manifest=mf,wave_config=config,
                 bucket_independent_expected_ready=ready,releases=refs,keys=keys,samples=samples)
            return idx,policy
        prev,_=scenario(old_wave,[3,4],'03_04')
        nxt,policy=scenario(base,[5,6],'05_06')
        def open_it(idx,label):
            p=g.CTL/f'{label}.json'
            ref=m.atomic(p,idx)
            return g.load_policy(m.Controls(),m,p,ref['sha256'])
        _,x,old_jobs,o,p=open_it(prev,'prior_fixture')
        check('older_03_04_has_32_independent_authorized_slots',len(old_jobs)==32 and x['keys']==886452)
        _,x,new_jobs,o,p=open_it(nxt,'next_fixture')
        check('new_05_06_selects_only_32_scoped_slots',len(new_jobs)==32 and x['keys']==834785)
        check('disjoint_waves_share_unmodified_B118_entry',not set(old_jobs)&set(new_jobs))
        fixed=g.connect(m,o,p,new_jobs)
        f,n=fixed.expected_paths(x['archive'],(5,2025))
        check('paths_derived_from_bound_archives',f.name=='job_05_2025' and n.name=='native'
              and o in f.parents and p.parent in n.parents)
        rejected('old_wave_slot_rejected_before_read',lambda:fixed.expected_paths(x['archive'],(3,2025)),'OWN_WAVE_SLOT_ONLY')
        pbad=prev['comparison']['wave_policy']
        rejected('mixed_wave_policy_rejected',lambda:open_it(nxt|dict(comparison=nxt['comparison']|
                     dict(wave_policy=pbad)),'mixed_wave'),'EXACT_WAVE_AND_ARCHIVE')
        rejected('cannot_drop_one_approved_year',lambda:open_it(nxt|dict(releases=nxt['releases'][:-1]),'missing_one'),
                 'EXACT_PLAN_SLOT_SET')
        rejected('cannot_adopt_actual_comparison_without_optin',lambda:open_it(nxt|dict(comparison=nxt['comparison']|
                      dict(automatic_numeric_comparison_authorized=False)),'without_optin'),'EXPLICIT_NUMERICAL')
        def mutate_policy(label,update,reason):
            alter=deepcopy(policy)
            update(alter)
            pin=m.atomic(g.CTL/f'{label}_policy.json',alter)
            bad=nxt|dict(comparison=nxt['comparison']|dict(wave_policy=pin))
            rejected(label,lambda:open_it(bad,label),reason)
        mutate_policy('cannot_change_encoded_cap',lambda p:p['caps'].update(encoded=2**26),'ORIGINAL_BOUNDED')
        mutate_policy('cannot_substitute_pending_overlay',lambda p:p.update(buckets=[27]),'OVERLAY_PENDING')
        mutate_policy('cannot_relabel_public_scope',lambda p:p.update(public_scope=prev['wave_plan']),'DECLARED_PUBLIC')
        mutant=nxt|dict(releases=[x|dict(keys=0) if i==0 else x for i,x in enumerate(nxt['releases'])])
        rejected('wrong_seat_count_in_release',lambda:open_it(mutant,'wrong_count'),'EXACT_PER_YEAR_RELEASE')
    check('real_payload_attempts_zero',not denied)
    receipt=g.original().atomic(ROOT/'generic_public_test_result.json',dict(status='PASS_ARTIFICIAL_TWO_WAVE_POLICY',
         checks=checks,pid=os.getpid(),numeric_calls=0,production_body_opens=0,prepared_body_opens=0,effects=False))
    print(json.dumps(dict(pid=os.getpid(),checks=len(checks),receipt=receipt),ensure_ascii=False),flush=True)

if __name__=='__main__':
    main()
