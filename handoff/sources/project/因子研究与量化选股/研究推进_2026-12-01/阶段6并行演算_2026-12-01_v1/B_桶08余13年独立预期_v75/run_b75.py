"""Reuse immutable B71 input/independent oracle/readback for predeclared A85 coordinates."""
from collections import Counter,defaultdict
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from types import ModuleType
import ast
import json
import os
import sys
import time
import traceback

import numpy as np
import pyarrow as pa

H=Path(__file__).resolve().parent
N=H.parent
A85=N/'A_MONTH61桶08余13年生产计划_v85'
B71=N/'B_跨期独立预期_2015_2025_v71'
B72=N/'B_A80公开轴独验与跨期比较准备_v72'
A85_MANIFEST='add4845dd82f8f2488aa3bd1828b303f650508a4540878ea46c6b32ffc5acb4b'
A85_SUMMARY='4926144e98276ff1b0c62e2dbcf9e9d0e53e6bc63fa761615d4e311b183193a8'
B71_MANIFEST='028886b8924165630b89b77d2041b0bbf4b5e0435d44d371c4f4fb5873143d42'
B72_MANIFEST='4f4c7d5f4f7d35cda46a01cce04503b1d88383ec95d85e1f684f4e8bc7b69196'
YEARS=tuple(y for y in range(2010,2026) if y not in (2010,2015,2025))


def need(ok,why):
    if not ok:raise ValueError(why)


def pinned(path,ref):
    b=path.read_bytes();h=sha256(b).hexdigest()
    need(h==(ref if isinstance(ref,str) else ref['sha256']) and (isinstance(ref,str) or len(b)==ref['bytes']),str(path))
    return b


def listed(raw):
    d=json.loads(raw);refs=d['files']
    return {x.get('relative_path') or Path(x['path']).name:x for x in refs}


def bootstrap():
    mf=pinned(B71/'delivery_manifest.json',B71_MANIFEST);refs=listed(mf)
    setup=[dict(path=str(B71/'delivery_manifest.json'),bytes=len(mf),sha256=B71_MANIFEST)]
    for modname,p in (('freeze_scope','freeze_scope.py'),('b71_oracle','run_expectations.py')):
        raw=pinned(B71/p,refs[p]);setup.append(dict(path=str(B71/p),bytes=len(raw),sha256=refs[p]['sha256']))
        mod=ModuleType(modname);mod.__file__=str(B71/p);sys.modules[modname]=mod
        exec(compile(raw,str(B71/p),'exec'),vars(mod))
    f=sys.modules['freeze_scope'];f.H=H
    mod.H=H
    return f,mod,setup


def indexed_bars(reader,f):
    refs,complete=f.load_A73(reader)
    p=f.LIVE/'native_index.json';idx=reader.json(p,refs[str(p)])
    need(len(complete['source_groups'])==13 and sum(g['facts']['bytes'] for g in complete['source_groups'])==63320321,
         'EXACT_A73_13_INPUT_PARTS')
    return idx,complete


def select(f,reader):
    refs=listed(reader.get(A85/'delivery_manifest.json',A85_MANIFEST))
    sp=A85/'remaining_13_bucket08.json';s=reader.json(sp,refs[sp.name]);need(refs[sp.name]['sha256']==A85_SUMMARY,
        'EXACT_A85_REMAINING_13_POLICY_PIN')
    need(s['bucket']==8 and s['remaining_keys']==455182 and tuple(s['years'])==YEARS and
         s['real_prepared_parquet_opens']==s['raw_quote_opens']==s['real_formula_calls']==0 and
         s['shared_prepared_input']['sha256']==f.A73_PIN,'A85_PUBLIC_PLAN_ONLY')
    a66=f.members(f.A66,reader);c79=f.members(f.C79,reader)
    c=reader.json(f.C79/'axis_recipe.json',c79['axis_recipe.json'])
    archive=reader.get(f.A66/'eligibility_axes.npz',a66['eligibility_axes.npz'])
    n=listed(reader.get(B72/'delivery_manifest.json',B72_MANIFEST))['audit_axis.py']
    code=reader.get(B72/'audit_axis.py',n);source=next(x for x in ast.parse(code).body if isinstance(x,ast.FunctionDef) and x.name=='independent_sets')
    env=dict(np=np,BytesIO=BytesIO,need=need)
    exec(compile(ast.Module([source],type_ignores=[]),'<pinned B72 eligibility decoder>','exec'),env)
    _,months,flags=env['independent_sets'](archive)
    c79rows=reader.json(f.C79/'batch_summaries_1024.json',c79['batch_summaries_1024.json'])
    hashes={int(x['year']):x for x in c79rows if x['bucket']==8}
    idx,comp=indexed_bars(reader,f)
    years={};coverage=Counter();seen=set()
    by={r['year']:r for r in s['serialized_year_plans']};need(set(by)==set(YEARS),'ALL_13_A85_YEAR_NODES')
    for year in YEARS:
        y=str(year);a=by[year];p=A85/f'bucket08_{year}_plan.json'
        plan=reader.json(p,refs[p.name]);sc=plan['exact_scope']
        month=[k for k in months if k.startswith(y)]
        membership={k:sorted(n for n in flags['eligible'][months.index(k)] if n%64==8) for k in month}
        clocks={k:c['clocks'][k] for k in month}
        allkeys=f.scope_keys(membership,c['source_ids']);full_hash=f.sha256(f.wire(allkeys)).hexdigest()
        need(sc['bucket']==8 and sc['year']==year and sc['membership']==membership and sc['source_ids']==c['source_ids'] and
             full_hash==sc['canonical_keys_sha256']==a['full_axis_sha256']==hashes[year]['canonical_key_sha256'] and
             len(allkeys)==a['keys']==hashes[year]['output_rows'],'A85_INDEPENDENT_FULL_C79_KEY_GEOMETRY')
        pick={};actual={};transition_all=0;transition_chosen=0;two_months=0;extra_months=0
        for k,eligible in membership.items():
            tr=set(eligible)&flags['transition'][months.index(k)];transition_all+=len(tr)
            out=eligible[:2]
            need(len(out)==2,'ACTUAL_A85_MONTH_SUPPORTS_BASE_TWO')
            extra=next((n for n in eligible if n in tr and n not in out),None)
            extras=[extra] if extra is not None else []
            actual[k]=out+extras
            two_months+=1;extra_months+=bool(extras);transition_chosen+=len(tr&set(actual[k]));seen.update(actual[k]);
            end=clocks[k]['observation_endpoint'];d=[f.choose(k,n,idx,tr,end) for n in actual[k]]
            pick[k]=dict(control=d[0],stress=d[1],additional=d[2:],observation_endpoint=end,score_at=clocks[k]['score_at'])
        samples=f.scope_keys(actual,c['source_ids'])
        prop=a['preoutcome_reference_sample_plan']
        need(plan['independent_sample']==prop and actual==prop['by_month'] and len(samples)==prop['keys']==61*(two_months*2+extra_months),
             'A85_EXACT_PREOUTCOME_COORDINATES')
        years[y]=dict(full_keys=len(allkeys),full_key_sha256=full_hash,sample_keys=len(samples),
             sample_key_sha256=f.sha256(f.wire(samples)).hexdigest(),sample=samples,picks=pick,monthly_axis=clocks,
             selected_security_months=len(samples)//61,extra_transition_security_months=extra_months,
             transition_candidates=transition_all,transition_candidates_included=transition_chosen)
        coverage.update(months=len(month),full_keys=len(allkeys),sample_keys=len(samples),transition_pairs=transition_all,
                        transition_pairs_included=transition_chosen,extra_transition_months=extra_months)
    need(coverage['months']==156 and coverage['full_keys']==455182 and len(seen)==24,'EXACT_A85_156_MONTH_AXIS')
    p=f.save(H/'prespecified_scope.json',dict(status='A85_COORDINATES_INDEPENDENTLY_VERIFIED_AND_PREFROZEN',bucket=8,
        years=years,sources=c['source_ids'],coverage=coverage,distinct_sample_natives=len(seen),
        unchanged_A85_sampling=True,pressure_selection_policy='All A85 coordinates: two lowest eligible each month plus first additional transition where available. B71 formula independence; this wider sample is A85, not the distinct-stress selection used for B71.',
        cache_opens=0,new_result_opens=0,labels_or_effects=0))
    return dict(status='PREQUOTE_SCOPE_READY',reader_bytes=dict(reader.bytes),coverage=coverage,distinct_sample_natives=len(seen),
        selection=p,formula_calls=0,quote_opens=0,source_opens=0,pid=os.getpid(),peak_rss_bytes=f.rss(),events=list(reader.reads.values()))


def scope_func(f,scope_pin):
    def load(reader):
        sel=reader.json(H/'prespecified_scope.json',scope_pin)
        need(sel['bucket']==8 and sel['cache_opens']==sel['new_result_opens']==sel['labels_or_effects']==0,'FROZEN_BEFORE_VALUEREAD')
        per=defaultdict(list);want=set()
        for year,y in sel['years'].items():
            for k,r in y['picks'].items():
                need(k.startswith(year),'B75_YEAR_SAMPLE')
                for p in [r['control'],r['stress'],*r['additional']]:
                    per[p['native']].append(dict(period_id=k,observation_endpoint=r['observation_endpoint'],score_at=r['score_at']))
            keys=y['sample'];need(len(keys)==y['sample_keys'] and f.sha256(f.wire(keys)).hexdigest()==y['sample_key_sha256'],
                                   'IMMUTABLE_B75_INDEPENDENT_SAMPLE_PER_YEAR')
            want.update(map(tuple,keys))
        need(len(want)==sel['coverage']['sample_keys'] and len(per)==sel['distinct_sample_natives']==24,'EXACT_B75_SAMPLES')
        return sel,per,want
    return load


def main():
    action=sys.argv[1];need(action in {'scope','input','expected','readback'},'B75_RUN_MODE')
    started=time.monotonic();pa.set_cpu_count(2);pa.set_io_thread_count(2)
    print(f'B75 {action} PID={os.getpid()}',flush=True)
    f,oracle,setup=bootstrap();r=f.Reader();stat=Counter();out={}
    try:
        oracle.resource_ok()
        if action=='scope':out=select(f,r)
        else:
            pre=r.json(H/'SAMPLE_FROZEN.json',sys.argv[2]);need(pre['status']=='PREQUOTE_SCOPE_READY','PINNED_B75_SCOPE_BEFORE_ALL_INPUT')
            oracle.scope=scope_func(f,pre['selection'])
            if action=='input':out=oracle.read_a73(r,stat)
            else:
                meta=oracle.input_receipt(r,sys.argv[3]);out=(oracle.compute(r,meta,stat) if action=='expected' else
                     oracle.readback(r,meta,sys.argv[4],stat))
                if action=='readback':out['status']='PASS_B75_13YEAR_INDEPENDENT_EXPECTED_ROWS_AND_DEPENDENCIES'
    except Exception:
        out.update(status='FAIL',error=traceback.format_exc());print(out['error'],flush=True);raise
    finally:
        name={'scope':'SAMPLE_FROZEN.json','input':'verified_input_v1/input_receipt.json','expected':'expected_v1/oracle_receipt.json',
              'readback':'expected_v1/readback_receipt.json'}[action];p=H/name;p.parent.mkdir(exist_ok=True)
        out.update(pid=os.getpid(),mode=action,wall_seconds=time.monotonic()-started,peak_rss_bytes=f.rss(),
                   bytes=dict(r.bytes),stats=dict(stat),reads=list(r.reads.values()),bootstrap_reads=setup,
                   A73_source_opens=0,other_bucket_opens=0,A85_numeric_results_opened=0,labels_and_effects=0,
                   formula_calls=out.get('keys',0) if action=='expected' else 0)
        f.save(p,out)
    print(json.dumps({k:out[k] for k in ('status','pid','coverage','keys','prepared_sample_rows','states_by_year','stats','bytes','peak_rss_bytes') if k in out},ensure_ascii=False),flush=True)


if __name__=='__main__':main()
