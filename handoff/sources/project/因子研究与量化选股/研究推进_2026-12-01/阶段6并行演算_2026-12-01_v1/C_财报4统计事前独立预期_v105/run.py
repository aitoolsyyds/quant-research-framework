"""Generate or verify the 72 predeclared independent results."""
import ast
import gzip
import io
import json
import os
import resource
import shutil
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

from binding import AUTH, AUTH_SHA, CONTROLS, HERE, descriptor, read_pinned, scope, sha
import statistics_oracle as o

T=o.T
C102=o.C104.parent/'C_财报47余额增长事前独立预期_v102'
CODE_NAMES=('binding.py','statistics_oracle.py','public_test.py','run.py')

def dump(name,value):
    with (HERE/name).open('x',encoding='utf-8') as output:
        json.dump(value,output,ensure_ascii=False,indent=2,default=str)
        output.write('\n')

def code_entries(interface):
    a=[descriptor(HERE/name) for name in CODE_NAMES]
    a.extend(descriptor(C102/name) for name in ('oracle.py','prepare.py','delivery_manifest.json'))
    a.append(descriptor(T.B60))
    a.append(descriptor(o.C104/'flow_oracle.py'))
    assert a[-1]['sha256']=='35f609424ae927dafea292dbb8db4d82df3de4956d5c5380c005728bcac17414'
    upstream=json.loads((C102/'delivery_manifest.json').read_bytes())['members']
    assert a[4:6]==[upstream[name] for name in ('oracle.py','prepare.py')]
    assert a[-2]['sha256']==T.B60_SHA
    return a

def freeze():
    auth,_,plan,spec,sample,interface=scope()
    public=HERE/'public_attempt02.log'
    assert 'C105_PUBLIC_PASS checks=34 sample_payload_opens=0' in public.read_text()
    for name in CODE_NAMES:
        ast.parse((HERE/name).read_bytes(),filename=name)
    code=code_entries(interface)
    upper=6*(sum(x['bytes'] for x in code)+AUTH.stat().st_size+
             sum(auth[k]['bytes'] for k in CONTROLS)+auth['local_input_pins'][2]['bytes']+1_048_576)
    assert upper<auth['control_bytes']
    dump('CODE_READY.json',dict(authority_sha256=AUTH_SHA,code=code,public=descriptor(public),
         artificial_checks=34,artificial_literal_sources=4,source_ids=plan['sources'],
         exact_sample=sample,input_allowlist=auth['local_input_pins'],control_proxy_upper_bytes=upper,
         sample_payload_bytes=auth['local_sample_bytes'],sample_payload_reads=0,
         production_answer_reads=0,original_preparation_reads=0,
         comparison=dict(rational='exact',decimal80_codec='abs1e-12_plus_rel1e-12',decimal_reference_precision=100),effects=False))
    print(json.dumps(descriptor(HERE/'CODE_READY.json'),ensure_ascii=False),flush=True)

def sample_load(auth, targets, interface):
    pins=auth['local_input_pins']
    raw={}
    for p in pins:
        name=Path(p['path']).name
        assert name not in raw
        raw[name]=read_pinned(p)
        print(f'LOCAL_INPUT_VERIFIED pid={os.getpid()} file={name} bytes={len(raw[name])}',flush=True)
    cp=json.loads(raw['INPUT_CHECKPOINT.json'])
    assert cp['sample_rows']==pins[0] and cp['reference']==pins[1] and cp['origin']=='REAL'
    reference=T.Reference(json.loads(raw['sample_reference.json']))
    grouped={sid:[] for sid in targets}
    ordinals=set()
    fieldset=set(interface['available_fields'])
    with gzip.GzipFile(fileobj=io.BytesIO(raw['sample_rows.ndjson.gz'])) as input_rows:
        for line in input_rows:
            record=json.loads(line)
            f,e,q=(record[k] for k in ('fact','evidence','quality'))
            assert f[T.ORD]==e[T.ORD]==q[T.ORD] and f[T.ORD] not in ordinals
            ordinals.add(f[T.ORD])
            assert fieldset<=f.keys() and fieldset<=q.keys() and {f'domain__{field}' for field in fieldset}<=q.keys()
            assert e['actual_available_at'] is e['actual_published_at'] is None
            for sid,row in T.bind(record,targets,reference):
                grouped[sid].append(row)
    assert len(ordinals)==cp['selected_report_rows']==1339
    return reference,grouped,len(ordinals),list(pins)

def source_branches(name,axes,target,reference,score,sid,cache,windows):
    return {dim:o.branch(name,dim,axis,target,score,reference,sid,cache,windows) for dim,axis in axes.items()}

def run():
    auth,_,plan,spec,sample,interface=scope()
    frozen=json.loads((HERE/'CODE_READY.json').read_bytes())
    assert frozen['code']==code_entries(interface) and frozen['public']==descriptor(HERE/'public_attempt02.log')
    assert frozen['input_allowlist']==auth['local_input_pins'] and frozen['exact_sample']==sample
    assert not (HERE/'expected_rows.ndjson.gz').exists()
    assert shutil.disk_usage(HERE).free>auth['disk_reserve_bytes']+auth['output_bytes']
    start=time.monotonic()
    print(f'C105_START pid={os.getpid()} exact_local_files=3 expected_keys=72',flush=True)
    targets={f'SHARADAR:{i}' for i in sample['native_ids']}
    reference,vintages,input_rows,ledger=sample_load(auth,targets,interface)
    score=T.instant(sample['decision_at'])
    target=T.month(T.as_date('2020-12-01'))
    specs={c['source_id']:c for c in spec['sources']}
    seen=set()
    states,reasons=Counter(),Counter()
    per_source=defaultdict(Counter)
    calendar_conflicts=set()
    model_missing_slots=0
    path=HERE/'expected_rows.ndjson.gz'
    partial=HERE/'expected_rows.partial.ndjson.gz'
    with gzip.open(partial,'xt',encoding='utf-8',compresslevel=4) as out:
        for sid in sorted(targets):
            axes,problem=T.catalog(vintages[sid],score)
            cache,windows={},{}
            for source in plan['sources']:
                c=specs[source]
                name=source.split(':')[1]
                if problem:
                    branches,required,merge_reason,used={},(),None,[]
                    raw,state,reason=None,'HELD',problem
                else:
                    branches=source_branches(name,axes,target,reference,score,sid,cache,windows)
                    for dim,branch_result in branches.items():
                        calendar_conflicts.update((sid,dim,mo) for mo in
                            branch_result['statistics'].get('strict4q_calendar_cadence_conflicts',[]))
                        model_missing_slots+=len(branch_result['unobserved_slots'])
                    chosen,required,merge_reason=T.merge(branches['ARY'],branches['ARQ'])
                    raw,state,reason=(chosen[k] for k in ('raw','state','reason'))
                    used=[leaf for dim in required for leaf in branches[dim]['used']]
                if state=='SOURCE_NULL' and (not used or reason=='NO_ACTIVE_DECLARED_REPORT'):
                    state,reason='HELD','NATIVE_REPORT_CATALOG_COVERAGE_NOT_PROVED:'+reason
                clocks=T.clocks(used)
                if state=='FINITE':
                    assert raw is not None and clocks and max(clocks)<=score
                else:
                    assert raw is None
                key=(sid,source,sample['period'],'raw_exact')
                assert key not in seen
                seen.add(key)
                states[state]+=1
                reasons[reason]+=1
                per_source[source][state]+=1
                row=dict(security_id=sid,source_id=source,period_id=sample['period'],component_id='raw_exact',
                         source_version=c['source_version'],project_version=c['project_version'],
                         parameters={'component':name},unit_basis=c['output_unit'],
                         producer_wire_kind='rational_exact',
                         raw_kind='rational_exact' if name in o.LONG else 'decimal100_reference',
                         numeric_comparison='exact_fraction' if name in o.LONG else 'abs1e-12_plus_rel1e-12',
                         raw_exact=str(raw) if raw is not None else None,state=state,reason=reason,origin='REAL',
                         signal_available_at=score.isoformat(),latest_input_available_at=T.iso(max(clocks,default=None)),
                         actual_published_at=None,actual_available_at=None,used=used,
                         branch_details=branches,merge_reason=merge_reason,required_branches=required)
                out.write(json.dumps(row,ensure_ascii=False,default=str,separators=(',',':'))+'\n')
            assert partial.stat().st_size<auth['output_bytes']
    assert seen=={(sid,s,sample['period'],'raw_exact') for sid in targets for s in plan['sources']}
    assert len(seen)==72 and len(per_source)==4
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    assert rss<auth['rss_bytes'] and sum(p.stat().st_size for p in HERE.iterdir() if p.is_file())<auth['output_bytes']
    partial.rename(path)
    dump('read_ledger.json',dict(local_inputs=ledger,opens_each=1,local_sample_body_bytes=1398957,
         local_checkpoint_control_bytes=1979,observed_input_and_control_bytes=1400936,
         prior_failed_attempt=dict(native_pid=59350,opens_each=1,body_bytes=1398957,checkpoint_control_bytes=1979),
         cumulative_local_sample_body_bytes=2797914,cumulative_local_checkpoint_control_bytes=3958,
         cumulative_exact_local_input_bytes=2801872,
         original_preparation_reads=0,original_table_or_zip_reads=0,producer_answer_reads=0))
    dump('EXPECTED_READY.json',dict(status='C105_INDEPENDENT_FIXED_SAMPLE_EXPECTATIONS_READY',
         expected_rows=descriptor(path),sample_native_count=len(targets),source_count=len(per_source),keys=len(seen),
         key_sha256=sha(json.dumps(sorted(seen),separators=(',',':')).encode()),
         period=sample['period'],decision_at=score.isoformat(),states=states,source_states=per_source,
         reasons=reasons,ordered_dependency_rows=True,strict4q_label_match_calendar_conflicts=sorted(calendar_conflicts),
         model_missing_slots=model_missing_slots,sample_rows=input_rows,pid=os.getpid(),rss_peak_bytes=rss,seconds=time.monotonic()-start,
         thread_cap=2,actual_historical_publication_proven=False,source_equivalence_claimed=False,effects=False))
    print(f'C105_COMPLETE pid={os.getpid()} results={len(seen)} states={dict(states)} rss={rss}',flush=True)

if __name__=='__main__':
    assert sys.argv[1:] in (['--freeze'],['--run'])
    (freeze if sys.argv[1]=='--freeze' else run)()
