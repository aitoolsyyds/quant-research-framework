"""Read-result binding for A96, reusing frozen B81/B76/B72 comparison logic."""
from datetime import datetime,timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from types import ModuleType

H=Path(__file__).resolve().parent
N=H.parent
B81=N/'B_A92合并独立审查与桶00比较准备_v81'
B84=N/'B_桶00余13年独立预期_v84'
A94=N/'A_MONTH61桶00余13年计划与事前抽样_v94'
A96=N/'A_MONTH61桶00余13年实际核算_v96'
A94_MAN='dc2654ea9db6a0a47479f5424d5c20292744176a625694d43ebc01100f009932'
B84_MAN='8371f3035585b2412e3d81b703c1e24a0a33bf259bedc010398b7cd4519bd6cc'
B84_READY='6f8987a3a9710c1395d8b1a698a4762e38bab67f235381f52a357880b20ee7ca'
B81_MAN='81c613d0b85875267c2a088cc4e955451d6b501b1a9342ef6cf4d96829611d70'
A96_RELEASE='7b601ab6334eab931d44787f1624ae2386d45ca42ba0314b723e5e8ab9e540ed'
YEARS=tuple(y for y in range(2010,2026) if y not in (2010,2015,2025))
EARLY={('201709',121792)}


def need(ok,reason):
    if not ok:
        raise ValueError(reason)


def pinned_delivery(path,hs,name):
    body=(path/'delivery_manifest.json').read_bytes()
    need(sha256(body).hexdigest()==hs,'FROZEN_DELIVERY_PIN')
    ref,=[x for x in json.loads(body)['files'] if x['relative_path']==name]
    raw=(path/name).read_bytes()
    need(len(raw)==ref['bytes'] and sha256(raw).hexdigest()==ref['sha256'],'FROZEN_CODE_PIN')
    return raw


def setup():
    p=B81/'compare_bucket00.py'; code=pinned_delivery(B81,B81_MAN,p.name)
    b=ModuleType('_b85_b81');b.__file__=str(p)
    exec(compile(code,str(p),'exec'),vars(b))
    b.YEARS,b.A93=YEARS,A96
    v,_=b.load_annual()
    base=b.B76/'annual_compare.py'
    main=pinned_delivery(b.B76,b.B76_MAN,base.name)
    b.patched(vars(v),base,main,{
        'load_expectations':{45450:91143,20008:19032},
        'compare_released':{'B75_expected_ready_sha256':'B84_expected_ready_sha256',
                           'PASS_A87_RELEASED_ANNUAL_RESULTS':'PASS_A96_BUCKET00_ANNUAL_RESULTS'},
    })
    v.B75,v.B75_READY=B84,B84_READY
    v.source_controls=lambda c,ax: source_controls(b,v,c,ax)
    inherited=v.listed
    v.listed=lambda doc,path: members(doc,path,inherited)
    return b,v


def members(doc,path,generic):
    """A96 repeats the A93 member policy, with the status observed in collect_a96.py."""
    roots={A96/f'year_{year}':year for year in YEARS}
    if path not in roots:
        return generic(doc,path)
    year=roots[path]
    production=path/'production_result.json'
    accepted={production,A96/'native'/f'exit_{year}.json',A96/'native'/f'native_{year}.log'}
    rows=doc['files']
    need(doc['status']=='PRODUCED_AWAITING_B84_INDEPENDENT_COMPARISON' and
         isinstance(rows,list) and len(rows)==3 and {Path(r['path']) for r in rows}==accepted and
         all(type(r['bytes']) is int and r['bytes']>0 and len(r['sha256'])==64 and
             all(c in '0123456789abcdef' for c in r['sha256']) for r in rows),
         'EXACT_A96_YEAR_PRODUCT_AND_TWO_NATIVE_DECLARATIONS')
    # Sibling declarations never enter the file-reader inventory.
    return {production.name:next(r for r in rows if Path(r['path'])==production)}


def source_controls(b,v,c,ax):
    aman=v.listed(c.json(A94/'delivery_manifest.json',A94_MAN),A94)
    a92=v.listed(c.json(b.A92/'delivery_manifest.json',b.A92_MAN),b.A92)
    for name in ('thinrunner.py','batch_axis.py','commit_guard.py','runtime_config.json'):
        c.get(b.A92/name,a92[name])
    idx=c.json(b.CTL/'A96桶00余13年实际演算放行索引_v1.json',A96_RELEASE)
    need(idx['status']=='A96_FULL13_REMAINING_BUCKET00_YEARS_RELEASED' and
         idx['B84_expected_ready_sha256']==B84_READY and idx['effect_authorized'] is False and
         idx['baseline_A92_unchanged'] is True and idx['A95_candidate_not_deployed'] is True and
         [r['year'] for r in idx['releases']]==list(YEARS),'A96_EXACT_PRODUCTION_CONTROLS')
    refs=v.listed(c.json(B84/'delivery_manifest.json',B84_MAN),B84)
    ready=c.json(B84/'EXPECTED_READY.json',B84_READY); public_refs=v.listed(ready,B84)
    need(ready['status']=='B84_EXPECTED_READY_BEFORE_BUCKET00_REMAINING13_PRODUCTION' and
         ready['production_output_opens']==0 and ready['effects_started'] is False and
         all(refs[name]==p for name,p in public_refs.items()),'UNMODIFIED_B84_PRECALCULATED_ORACLE')
    plan_set=c.json(A94/'bucket00_remaining_13.json',aman['bucket00_remaining_13.json'])
    acceptance=plan_set['existing_input_acceptance']
    c.json(Path(acceptance['path']),acceptance)
    selection=c.json(B84/'prespecified_scope.json',refs['prespecified_scope.json'])
    authority=c.json(A94/'prespecified_scope.json',ready['A94_plan'])
    cohort={row['year']:row for row in plan_set['years']}
    need(len(cohort)==len(idx['releases'])==13 and set(cohort)==set(YEARS),'COMPLETE_A94_PLAN')
    _,complete,inherited=b.metadata(c)
    pins={g['facts']['path']:g['facts'] for g in complete['source_groups']}
    all_windows={}
    for native,rec in inherited['observations'].items():
        for f in rec['windows']:
            all_windows[(f['path'],f['cache_row_group'])]=(int(native),f)
    union=authority['exact_union_prepared_parts']
    need(len(union)==12 and len({(r['pin']['path'],f['row_group']) for r in union for f in r['exact_row_groups']})==
         authority['exact_union_frame_count']==700,'EXACT_A94_INPUT_FRAME_COUNT')
    for item in union:
        pin=item['pin'];need(pins[pin['path']]==pin,'NO_D75_INPUT_PIN_CHANGE')
        for frame in item['exact_row_groups']:
            native,f=all_windows[(pin['path'],frame['row_group'])]
            need(native==frame['native'] and f['rows']==frame['rows_before_clipping'] and f['hash']==frame['frame_hash'] and
                 f['source_group']==frame['source_group'] and f['day_start']<=frame['cap'],'NO_D75_FRAME_IDENTITY_CHANGE')
    input_receipt=c.json(B84/'verified_input_v1/input_receipt.json',refs['verified_input_v1/input_receipt.json'])
    out_reference=input_receipt['public_reference_checkpoints']
    want_ref=complete['public_references']
    need(input_receipt['D75_manifest_sha256']==b.INPUT_SHA and set(out_reference)==set(want_ref) and
         all(all(out_reference[k][f]==want_ref[k][f] for f in ('bytes','sha256')) for k in want_ref) and
         sum(p['bytes'] for p in want_ref.values())==301548,'UNCHANGED_REFERENCE_DAY_AND_RATE_BYTES')
    units=c.json(A94/'source_unit_contract.json',aman['source_unit_contract.json'])['sources']
    expected=c.json(B84/'expected_v1/oracle_receipt.json',refs['expected_v1/oracle_receipt.json'])['source_contracts']
    need(set(units)==set(expected)==set(selection['sources']) and len(units)==61,'ALL_61_NATIVE_SOURCE_CONTRACTS')
    for sid,a in units.items():
        e=expected[sid]
        need(all(a[k]==e[k] for k in ('source_version','project_version','parameters')) and a['raw_kind']=='float64' and
             a['output_unit']==e['unit'] and (a['family']=='REFERENCE5' or a['input_role_units']==e['input_fields']),
             'MATCHED_SOURCE_UNIT_AND_PARAMETER_CONTRACT:'+sid)
    patch={}
    for n,h in (('supply_a89.py','d7ca7c5972b3a8fa95a07a76232c006be14ecb91878dceb1c4fe158eb26258dc'),
                ('scoped_a89.py','fc4bf46ccd65c524e96ece742b66bf0f1576505af63f18ec1404a520d7080464')):
        p=b.A89/n;patch[n]=dict(path=str(p),bytes=len(c.get(p,h)),sha256=h)
    builds=dict(commit_schema_version='A80_BUCKET_YEAR_MICROBATCH_CHECKPOINT_V1',
                commit_verifier_sha256=a92['commit_guard.py']['sha256'],checkpoint_launcher_sha256=a92['thinrunner.py']['sha256'],
                checkpoint_runtime_config_sha256=a92['runtime_config.json']['sha256'])
    summaries={};records={};early=set()
    for rel in idx['releases']:
        year=rel['year'];y=str(year)
        row=cohort[year];one=ready['years'][y];exp=selection['years'][y];approved=authority['years'][y]
        loc=b.CTL/f'A96桶00_{year}剩余年度实际演算放行_v1.json'
        rp={k:rel[k] for k in ('path','bytes','sha256')};r=c.json(loc,rp)
        loc=A94/f'bucket00_{year}_plan.json';pr=r['batch_plan'];plan=c.json(loc,pr);s=plan['exact_scope']
        need(pr==row['exact_plan'] and all(pr[k]==aman[loc.name][k] for k in ('bytes','sha256')),
             'PREDECLARED_ANNUAL_PLAN')
        need(r['status']=='A96_BUCKET00_REMAINING13_REAL_VALUES_RELEASED' and r['year']==s['year']==year and
             r['bucket']==s['bucket']==0 and r['profile']=='MONTH61_C79_FORMAL_BUCKET_YEAR_NEXT_CLOSE_PLUS_ONE_V1' and r['run_path']==str(b.A92/f'run_bucket00_{year}_a94') and
             r['independent_input_acceptance_sha256']==acceptance['sha256'] and r['peak_rss_cap_bytes']==2*2**30 and
             r['prepared_manifest']==plan_set['cache_manifest'] and r['prepared_manifest']['sha256']==b.INPUT_SHA and
             r['released_phases']==['baseline'] and not r.get('unavailable_ordinary_overlay_ids',[]) and
             r['real_factor_execution_released'] is True and r['baseline_A92_cache_policy_unchanged'] is True and
             r['efficacy_started'] is False and r['stop_before_efficacy'] is True and
             r['independent_expectations_sha256']==B84_READY and r['independent_expectations_path']==str(B84/'EXPECTED_READY.json') and
             r['empty_history_unit_members']==patch and r['batch_axis_code_sha256']==a92['batch_axis.py']['sha256'] and
             r['launcher_sha256']==builds['checkpoint_launcher_sha256'] and r['verifier_sha256']==builds['commit_verifier_sha256'] and
             r['runtime_config_sha256']==builds['checkpoint_runtime_config_sha256'] and r['checkpoint_schema_version']==builds['commit_schema_version'],
             'UNCHANGED_A92_RENDERER_D75_SOURCE_AND_A89_UNIT_PATCH')
        keys=ax.key_array(s['membership'],s['source_ids']);full=set(keys); sample=set(map(tuple,exp['sample']))
        need(s['source_ids']==selection['sources'] and len(keys)==len(full)==r['expected_keys']==rel['keys']==one['full_keys']==row['expected_keys'] and
             b.digest(b.canonical(keys))==s['canonical_keys_sha256']==r['batch_key_sha256']==one['full_key_sha256']==approved['full_key_sha256'] and
             len(sample)==len(exp['sample'])==one['sample_keys']==r['independent_numeric_samples']==1464 and
             sample<=full and exp['sample']==approved['sample'] and
             b.digest(b.canonical(sorted(sample)))==one['sample_key_sha256']==approved['sample_keys_sha256'] and sum(one['states'].values())==1464,
             'EXACT_A94_ALL_KEYS_AND_FROZEN_B84_SAMPLE')
        need(set(s['native_ids'])=={n for ids in s['membership'].values() for n in ids} and not set(s['native_ids'])&{641563,641950},
             'BASE_ONLY_TARGET_AXIS')
        used=set(); microbatches=0
        for phase in plan['phase_keys'].values():
            for node in phase['microbatches']:
                part={k for k in full if k[0] in phase['periods'] and k[1] in node['native_ids']}
                need(used.isdisjoint(part) and len(part)==node['keys']<=2048 and
                     b.digest(b.canonical(sorted(part)))==node['expected_canonical_key_sha256'],'EXACT_MICROBATCH_KEY_AND_SIZE')
                used.update(part);microbatches+=1
        need(used==full and set(exp['monthly_axis'])==set(s['scheduled_clocks']),'COMPLETE_ANNUAL_UNION_AND_MONTH_CLOCK')
        for month,t in s['scheduled_clocks'].items():
            a=exp['monthly_axis'][month]
            need(a==approved['reference_monthly_axes'][month] and
                 [t[k] for k in ('observation_endpoint','signal_available_at','qualification_model_clock','observation_ready_at')]==
                 [a[k] for k in ('observation_endpoint','score_at','qualification_model_at','baseline_B53_at')] and
                 datetime.fromisoformat(a['score_at'])==datetime.fromisoformat(a['baseline_B53_at'])+timedelta(seconds=1),'EXACT_MODEL_CLOCK_AND_ENDPOINT')
            for native in s['membership'][month]:
                if not any(g['day_start']<=a['observation_endpoint'] for g in inherited['observations'].get(str(native),{'windows':[]})['windows']):
                    early.add((month,native))
                    need((month,native) in EARLY and all((month,native,k,'raw') in sample for k in s['source_ids']),
                         'EXACT_EARLY_HISTORY_WITH_ALL_61_SAMPLES')
        summaries[year]=dict(full_keys=len(keys),sample_keys=len(sample),full_sha=one['full_key_sha256'],
                             sample_sha=one['sample_key_sha256'],plan_sha=pr['sha256'],release_sha=rp['sha256'],parts=microbatches)
        records[year]=dict(plan=plan,release=r,release_ref=rp,profile=dict(sample=sample,full_sha=one['full_key_sha256'],
                            axes=exp['monthly_axis'],membership=s['membership'],sample_states=one['states']))
    need(early==EARLY and sum(s['full_keys'] for s in summaries.values())==idx['keys']==392596 and
         sum(s['sample_keys'] for s in summaries.values())==idx['samples']==19032,'EXACT_A96_AND_ONE_EARLY_CASE')
    return public_refs,builds,summaries,records


def controller_readset(b,path,hs):
    need(path.parent==b.CTL and path==path.resolve(),'EXACT_CONTROLLER_READSET_PATH')
    data=b.read(path,hs); doc=json.loads(data)
    need(doc['B84_expected_ready_sha256']==B84_READY and doc['efficacy'] is False and
         doc.get('status')!='METADATA_INVENTORY_NOT_A_READ_AUTHORITY','FROZEN_CONTROLLER_PRODUCTION_RESULT_READSET')
    years=[row['year'] for row in doc['years']]
    need(0<len(years)<=2 and len(years)==len(set(years)) and set(years)<=set(YEARS),'EXACT_ONE_OR_TWO_A96_YEARS')
    for item in doc['years']:
        root=A96/f'year_{item["year"]}'
        need(item['manifest']['path']==str(root/'delivery_manifest.json') and
             item['production_result']['path']==str(root/'production_result.json'),'ONLY_A96_FROZEN_YEAR_ENVELOPES')
    return years,data


def batch(b,path,hs,command):
    need(path.parent==b.CTL and path==path.resolve(),'EXACT_CONTROLLER_INDEX_PATH')
    index=json.loads(b.read(path,hs))
    need(index['efficacy'] is False and index.get('parallel_comparators',1)==1,'SINGLE_NUMERIC_COMPARATOR')
    jobs=[]; granted=set()
    for item in index['readsets']:
        f=Path(item['path'])
        years,raw=controller_readset(b,f,item['sha256'])
        need(len(raw)==item['bytes'] and granted.isdisjoint(years),'DEDUPLICATED_CONTROLLER_RESULT_SCOPES')
        granted.update(years);jobs.append((years,f,item['sha256']))
    need(jobs,'NONEMPTY_CONTROLLER_RESULT_READ_INDEX')
    active=[]
    for years,f,h in jobs:
        label='_'.join(map(str,years))
        output=N/f'B_A96实际独验_v85_{label}_{h[:12]}'
        prior=[p for p in N.glob('B_A96实际独验_v85_*') if p.is_dir() and
               set(map(str,years)) & set(p.name.split('_')[3:-1])]
        if prior or output.exists():
            # Only the same exact completed receipt can be skipped as a success.
            rp=output/'result.json'
            old=json.loads(rp.read_bytes()) if rp.is_file() else {}
            reusable=old.get('readset_sha256')==h and old.get('status')=='PASS_A96_BUCKET00_ANNUAL_RESULTS' and set(old['years'])==set(map(str,years))
            print(json.dumps(dict(years=years,status='ALREADY_VERIFIED' if reusable else
                  'EXISTS_CHECK_RECEIPT_NO_AUTOMATIC_REPLAY',paths=[str(p) for p in prior])),flush=True)
            active.append(0 if reusable else 1)
            continue
        proc=subprocess.Popen([sys.executable,str(command),'--compare',str(f),h,str(output)])
        print(json.dumps(dict(years=years,pid=proc.pid,output=str(output))),flush=True)
        active.append(proc.wait())
    return 1 if any(active) else 0


def main():
    for name in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','ARROW_NUM_THREADS'):
        os.environ[name]='2'
    os.environ['PYTHONDONTWRITEBYTECODE']='1'
    sys.dont_write_bytecode=True
    b,v=setup()
    flag=sys.argv[1] if len(sys.argv)>1 else ''
    if flag=='--batch':
        need(len(sys.argv)==4,'INDEX_AND_SHA_REQUIRED')
        return batch(b,Path(sys.argv[2]),sys.argv[3],Path(__file__).resolve())
    need(flag=='--compare' and len(sys.argv)==5,'CONTROLLER_EXACT_RESULT_READSET_REQUIRED')
    readset,digest,output=Path(sys.argv[2]),sys.argv[3],Path(sys.argv[4])
    controller_readset(b,readset,digest)
    need(output.parent==N and output==output.resolve() and not output.exists() and
         shutil.disk_usage(N).free>=8*2**30,'NEW_RESULT_ROOT_AND_DISK_RESERVE')
    return v.compare_released(readset,digest,output)


if __name__=='__main__':
    raise SystemExit(main())
