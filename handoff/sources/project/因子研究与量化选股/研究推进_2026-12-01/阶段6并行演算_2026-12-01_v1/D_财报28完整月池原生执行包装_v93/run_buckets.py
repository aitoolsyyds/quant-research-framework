"""D93 native wrapper for one D92 prepared load and atomic per-bucket outputs."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import time
from types import ModuleType, SimpleNamespace

import pyarrow as pa

H=Path(__file__).resolve().parent
B=H.parent
CTL=B.parents[1]/'中控/新中控接手_2026-12-01'
D92=B/'D_财报28完整月池演算准备_v92'
D92_SHA='b346a1a1abaf1471547da6b7e07fa7682c8f3bebd6ce8cb42a1b601f9aa7788f'
D91_BIND_SHA='f9941edfc4c27e34d58afe5ef0499ff35fbc01086df3bdaabd28b023cc9b845b'
STATUS='D93_FISCAL28_EXACT_FULL_POOL_REAL_CALCULATION_RELEASED'


def need(v, message):
    if not v:
        raise ValueError(message)


def pin(path):
    with path.open('rb') as f:h=hashlib.file_digest(f,'sha256').hexdigest()
    return dict(path=str(path),bytes=path.stat().st_size,sha256=h)


def pinned(spec):
    p=Path(spec['path'])
    need(p.is_absolute() and p.resolve()==p,'D93_EXACT_ABSOLUTE_PATH')
    raw=p.read_bytes()
    need((len(raw),hashlib.sha256(raw).hexdigest())==(spec['bytes'],spec['sha256']),'D93_FILE_PIN_DRIFT')
    return raw


def obj(p):
    return json.loads(pinned(p))


def target_key(row):
    return row['security_id'],row['source_id'],row['period_id'],row['component_id']


def key_digest(keys):
    h=hashlib.sha256()
    for k in sorted(keys):
        h.update(('\t'.join(k)+'\n').encode('utf-8'))
    return h.hexdigest()


def layout(plan):
    groups=defaultdict(list)
    for n in plan['targets']:
        need(n.startswith('SHARADAR:') and n.split(':')[1].isdigit(),'D93_NATIVE_ID')
        groups[int(n.split(':')[1])%64].append(n)
    return dict(sorted(groups.items()))


def keys_for(plan,natives):
    return {(n,s,plan['period'],'raw_exact') for n in natives for s in plan['sources']}


def boot():
    dpin=pin(D92/'delivery_manifest.json')
    need(dpin['sha256']==D92_SHA,'D93_EXACT_D92_MANIFEST')
    m=obj(dpin)['members']
    binding_pin=pin(D92/'D91独立结构验收绑定.json')
    need(binding_pin['sha256']==D91_BIND_SHA,'D93_EXACT_PREPARED_SCOPE_ACCEPTANCE')
    binding=obj(binding_pin)
    plan=obj(m['execution_plan.json'])
    sample=obj(m['sample_preregistration.json'])
    need(m['execution_plan.json']==binding['readset'] and m['sample_preregistration.json']==binding['independent_QA_sample']
         and binding['D92_existing_manifest']==dpin and binding['D91_index']==plan['d91_index']
         and sample['required_keys']==504,'D93_PREPARED_SAMPLE_AND_CONTROL_LINKS')
    producer=m['runner.py']
    source=pinned(producer)
    d92=ModuleType('_d93_frozen_d92_runner')
    d92.__file__=producer['path']
    exec(compile(source,producer['path'],'exec'),d92.__dict__)
    d92.official_shape(plan)
    allpins=[plan['reference_snapshot'],*(p for q in plan['prepared_reads']['parts'] for p in q['files'].values())]
    need(len(allpins)==len({p['path'] for p in allpins})==709 and
         sum(p['bytes'] for p in allpins)==350760923,'D93_SINGLE_PREPARED_READSET')
    caps=plan['prospective_caps']
    need(caps['rss_bytes']==2<<30 and caps['threads']==2 and caps['output_bytes']==256<<20,
         'D93_FIXED_RESOURCE_CAP')
    parts=layout(plan)
    need(len(parts)==64 and sum(len(x) for x in parts.values())==len(plan['targets'])==2590
         and len(keys_for(plan,plan['targets']))==72520,'D93_EXACT_64_BUCKET_72520_KEY_UNION')
    return SimpleNamespace(d92=d92,dpin=dpin,binding=binding_pin,plan=plan,manifest=m,
                          sample=sample,allpins=allpins,parts=parts,caps=caps)


def release_contract(b):
    return dict(status=STATUS,configuration='D93_EVIDENCE_BOUND_ARY28_202012_NATIVE_BUCKETS',
        D92_manifest=b.dpin,D91_structure_binding=b.binding,D92_execution_plan=b.manifest['execution_plan.json'],
        preregistered_sample=b.manifest['sample_preregistration.json'],D91_index=b.plan['d91_index'],
        period=b.plan['period'],decision_at=b.plan['decision_at'],native_ids=2590,expected_keys=72520,
        prepared_files=709,prepared_bytes=350760923,caps=b.caps,
        independent_sample_expected_keys=504,independent_expectations_frozen_before_producer=True,
        original_source_reads=False,future_labels=False,effects=False)


def authorize(b,args):
    p=args.release
    need(p is not None and p.resolve()==p and p.parent==CTL and args.release_sha256,
         'D93_NO_PREPARED_READ_BEFORE_EXTERNAL_RELEASE')
    pp=pin(p)
    need(pp['sha256']==args.release_sha256,'D93_RELEASE_PIN')
    r=obj(pp)
    core=release_contract(b)
    need(all(r.get(k)==v for k,v in core.items()),'D93_INCORRECT_RELEASE_CONTRACT')
    own=pin(H/'delivery_manifest.json')
    need(r['D93_manifest']==own,'D93_CURRENT_WRAPPER_FREEZE')
    m=obj(own)['members']
    for k in ('run_buckets.py','bucket_plan.json','artificial_result.json','release_schema.json'):
        need(pin(H/k)==m[k],'D93_FROZEN_RUNTIME_MEMBER_DRIFT')
    ready=r['independent_expectations_readiness']
    q=Path(ready['path'])
    need(q.name.endswith('READY.json') and q.is_relative_to(B)
         and ready['bytes']<=65536,'D93_READ_B96_READINESS_METADATA_ONLY')
    doc=obj(ready)
    need(isinstance(doc.get('status'),str) and doc['status']
         and not set(doc)&{'rows','raw_values','expected_values','feature_values','records'},
         'D93_EXPECTATIONS_OUTPUT_IS_NOT_A_READINESS_RECEIPT')
    pub=obj(b.manifest['transitive_public_controls.json'])
    planned_control=pub['observed_bytes']
    for source in pub['observed_members']:
        pinned({k:source[k] for k in ('path','bytes','sha256')})
        planned_control+=source['bytes']
    need(planned_control < b.caps['control_bytes'],'D93_CONSERVATIVE_CODE_CONTROL_BUDGET')
    # The actual independent expectation rows are intentionally never opened here.
    return pp,ready


class Budget:
    def __init__(self,out,cap,d92):
        self.out=out
        self.cap=cap
        self.rss=d92.rss
    def check(self):
        n=sum(p.stat().st_size for p in self.out.rglob('*') if p.is_file())
        need(n<=self.cap['output_bytes'] and self.rss()<=self.cap['rss_bytes'],
             'D93_OUTPUT_OR_RSS_BUDGET')
        return n


def execute_buckets(out,plan,data,stack,d92,origin,events,budget,*,calculation=None):
    if calculation is None:
        calculation=d92.calculate_pool
    expected=keys_for(plan,plan['targets'])
    committed=set()
    index=[]
    all_states=Counter()
    for j,natives in layout(plan).items():
        request=dict(plan,targets=natives)
        wanted=keys_for(plan,natives)
        got=set()
        states=Counter()
        dest=out/f'bucket{j:02d}.jsonl.gz'
        tmp=dest.with_name(dest.name+'.pending')
        receipt=out/f'bucket{j:02d}.commit.json'
        need(not any(p.exists() for p in (dest,tmp,receipt)),'D93_EXCLUSIVE_BUCKET_OR_UNVERIFIED_RESTART')
        events(dict(event='BUCKET_STARTED',bucket=j,keys=len(wanted),natives=len(natives)))
        try:
            with tmp.open('xb') as fp:
                with gzip.GzipFile(filename='',mode='wb',fileobj=fp,mtime=0,compresslevel=4) as gz:
                    def emit(n,rows):
                        nkeys=keys_for(plan,[n])
                        need(n in natives and len(rows)==len(nkeys) and {target_key(r) for r in rows}==nkeys,
                             'D93_NATIVE_CLOCK_GROUP_KEYS')
                        signal=datetime.fromisoformat(plan['decision_at'])
                        for r in rows:
                            key=target_key(r)
                            need(key not in got and key in wanted and r['signal_available_at']==signal.isoformat()
                                 and r['origin']==origin and r['actual_available_at'] is r['actual_published_at'] is None,
                                 'D93_NATIVE_CLOCK_AND_NULL_ACTUALS')
                            state=r['state']
                            need(state in ('FINITE','SOURCE_NULL','HELD','REJECTED')
                                 and (r['raw_exact'] is None)==(state!='FINITE'),'D93_TYPED_RAW_STATE')
                            if state=='FINITE':
                                need(datetime.fromisoformat(r['latest_input_available_at'])<=signal,
                                     'D93_FINITE_FEATURE_FUTURE_DEPENDENCY')
                            states[state]+=1
                            got.add(key)
                            gz.write(d92.jsonline(r))
                        if len(got)%(len(plan['sources'])*16)==0:
                            gz.flush();fp.flush()
                            budget.check()
                    returned=calculation(request,stack,data,origin,emit)
                    need(got==wanted and dict(states)==returned,'D93_BUCKET_ALL_UNIQUE_KEYS_AND_STATE_COUNTS')
                fp.flush();os.fsync(fp.fileno())
            held_file=pin(tmp)
            manifest=dict(status='D93_ATOMIC_VALID_BUCKET',bucket=j,origin=origin,keys=len(got),states=dict(states),
                expected_keys_sha256=key_digest(wanted),input_context=dict(native_count=len(natives),
                 decision_at=plan['decision_at'],provider_identity=id(data)),payload=dict(held_file,path=str(dest)))
            staged_receipt=receipt.with_name(receipt.name+'.staged')
            d92.write_json(staged_receipt,manifest)
            budget.check()
            tmp.rename(dest)
            staged_receipt.rename(receipt)
            committed.update(got)
            all_states.update(states)
            index.append(pin(receipt))
            events(dict(event='BUCKET_COMMITTED',bucket=j,keys=len(got),commit=index[-1]))
        except BaseException as e:
            d92.write_json(out/f'bucket{j:02d}.failed.json',dict(status='D93_BUCKET_FAILED_RETAINED',
                bucket=j,expected_keys=len(wanted),staged_keys=len(got),error=repr(e),
                prior_committed_buckets=len(index),prior_committed_keys=len(committed),
                manual_verified_continuation_required=True,no_retry_or_prepared_reread=True))
            events(dict(event='BUCKET_FAILED_RETAINED',bucket=j,staged_keys=len(got)))
            raise
    need(committed==expected and sum(all_states.values())==len(expected),'D93_FULL_ALL_TUPLE_KEYS_CONSISTENT')
    return index,dict(all_states),key_digest(expected)


def real(b,release,independent):
    out=H/'full202012_run_v1'
    need(not out.exists() and shutil.disk_usage(H).free>=b.caps['disk_reserve_bytes']+b.caps['output_bytes'],
        'D93_EXCLUSIVE_RUN_OR_RESERVE')
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    out.mkdir()
    d92=b.d92
    started=time.monotonic()
    budget=Budget(out,b.caps,d92)
    with (out/'read_ledger.jsonl').open('xb') as log:
        def note(event):log.write(d92.jsonline(event));log.flush()
        note(dict(event='D93_REAL_START',pid=os.getpid(),release=release,independent_readiness=independent,
                  prepared_reads_before=0))
        print('D93_REAL_START',os.getpid(),flush=True)
        reader=d92.PreparedReader(b.allpins,note,350760923)
        try:
            d92stack=d92.stack(b.plan)
            data=d92.load_pool(b.plan,reader,d92stack,'REAL',b.caps['rss_bytes'])
            need(len(reader.seen)==709 and reader.bytes==350760923,'D93_EXACT_SINGLE_PASS_COMPLETE')
            d92.write_json(out/'premath.json',dict(status='D93_PREMATH_PROVIDER_COMMITTED',expected_keys=72520,
                provider_identity=id(data),counts=data.counts,uncertain_report_axis=data.uncertain_report_axis,
                decision_at=b.plan['decision_at'],financial_catalog_completed=False,prepared_read_count=709,
                snapshot_bound=True))
            note(dict(event='D93_PREMATH_COMMITTED',prepared_reads=709))
            def progress(x):
                note(x)
                if x['event']=='BUCKET_COMMITTED':
                    print('D93_BUCKET_COMMITTED',x['bucket'],x['keys'],flush=True)
            commits,states,key_sha=execute_buckets(out,b.plan,data,d92stack,d92,'REAL',progress,budget)
            d92.write_json(out/'result.json',dict(status='D93_72520_REAL_KEYS_READY_FOR_INDEPENDENT_COMPARISON',
                 keys=72520,states=states,key_digest=key_sha,bucket_commits=commits,rss=d92.rss(),
                 prepared_objects=709,prepared_bytes=reader.bytes,original_source_reads=0,labels_effects=0,
                 elapsed_seconds=time.monotonic()-started,independent_arithmetic_QA_done=False))
            budget.check()
            note(dict(event='D93_COMPLETE'))
        except BaseException as e:
            note(dict(event='D93_FAILURE_RETAINED',error=repr(e),prepared_started=len(reader.seen),
                      prepared_returned_bytes=reader.bytes,no_auto_retry=True))
            raise


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute',action='store_true')
    parser.add_argument('--release',type=Path)
    parser.add_argument('--release-sha256')
    args=parser.parse_args()
    b=boot()
    if args.execute:
        release,ready=authorize(b,args)
        real(b,release,ready)
    else:
        from test_public import test
        test(b)

if __name__=='__main__':
    main()
