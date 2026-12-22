"""Bounded independent A84/D74 audit with newly created artificial Arrow inputs."""
from collections import Counter
from contextlib import ExitStack
from copy import deepcopy
from datetime import date, datetime, timezone
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType, SimpleNamespace
import ast
import json
import os
import resource
import sys

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
N=H.parent
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
A84=N/'A_MONTH61预检与全价量缓存接入_v84'
PARENT=N/'A_MONTH61原档行组边界修复_v82_1'
D74=N/'D_其余63桶价量共享缓存准备_v74'
D75=N/'D_桶00全价量缓存实际准备_v75'
A68=N/'A_MONTH61校准输入物化_v68'
A66=N/'A_正式月度61网格与列式原型_v66'
C79=N/'C_正式MONTH61资格批次轴_v79'
B71=N/'B_跨期独立预期_2015_2025_v71'
B72=N/'B_A80公开轴独验与跨期比较准备_v72'
PINS={A84:'a7ee917008d22f2509d9ac533e1f88618d291b67423cd79950b2875f48fde625',
      PARENT:'2651a8fa28db33fb3760fc7fbccd621cb7814b3afeae63648078bbb94568c79b',
      D74:'720f33dca171cbe16ec2f897dab9f4fe2b71400ba5c878dd4884ad5a40cd07dc',
      A68:'7479dc9027569d80b5a0a70dd3e219869d06f5006d1ca7dcd37604086cd89f55',
      A66:'ea8acad0e6ca15c2c8b1875cc475408ab9f04a1b45f2241a1be70dae57d05b28',
      C79:'7368e59f9cb616800d51b472b92df0f9ed08526686064d7dcec1567d65d2c82e',
      B71:'028886b8924165630b89b77d2041b0bbf4b5e0435d44d371c4f4fb5873143d42',
      B72:'4f4c7d5f4f7d35cda46a01cce04503b1d88383ec95d85e1f684f4e8bc7b69196'}
D75_PIN='9531705a85f35e27226cf7b2945627713b28a9c2d174c736a9518bf7c69bfdec'
D74_CONTRACT='D74_SHARED_BASE_QUOTE_INPUT_V1'
D74_SCHEMA='A73_SHARED_FULL_14_COLUMNS_NORMALIZED_V1'
INPUT_SHA='8305bca727f68bd519950a100f3601ee13b194d96ebf789beb1898094bbb1e29'
A73=N/'A_首完整桶年共享输入与薄接入_v73'
MiB=2**20


def check(ok,reason):
    if not ok:raise ValueError(reason)


def digest(b):return sha256(b).hexdigest()

def wire(x):return json.dumps(x,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()

def pin(p,b):return dict(path=str(p),bytes=len(b),sha256=digest(b))

def stat(p):
    s=p.stat();return (s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns)

def rss():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


class Reads:
    def __init__(self):self.events={};self.cache={};self.bytes=0
    def get(self,p,ref):
        p=Path(p);key=ref if isinstance(ref,str) else ref['sha256'];st=stat(p)
        check(p==p.resolve() and p.suffix in {'.json','.py','.npz'} and 'dependency_windows' not in p.name and
              self.bytes+st[2]<=64*MiB and rss()<1024*MiB,'ONLY_BOUNDED_CODE_OR_METADATA')
        if p in self.cache:
            check(self.events[p]['sha256']==key,'METADATA_CONFLICT');return self.cache[p]
        b=p.read_bytes(); q=pin(p,b)
        check(stat(p)==st and len(b)==st[2] and q['sha256']==key and
            (isinstance(ref,str) or ref.get('path',str(p))==str(p) and ref['bytes']==len(b)),f'EXACT_PIN:{p.name}')
        self.events[p]=q;self.cache[p]=b;self.bytes+=len(b)
        return b
    def json(self,p,ref):return json.loads(self.get(p,ref))
    def members(self,p):
        doc=self.json(p/'delivery_manifest.json',PINS[p]); a=doc.get('files') or doc['members']
        if isinstance(a,dict):return a
        return {r.get('relative_path') or str(Path(r['path']).relative_to(p)):r for r in a}
    def member(self,p,name):return self.get(p/name,self.members(p)[name])


def load_module(name,p,raw):
    m=ModuleType(name);m.__file__=str(p);sys.modules[name]=m
    exec(compile(raw,str(p),'exec'),vars(m));return m


def functions(raw,classes=None):
    return {x.name:x for x in ast.parse(raw).body if isinstance(x,classes or (ast.FunctionDef,ast.ClassDef))}


def extract(raw,names,env):
    defs=functions(raw)
    check(set(names)<=set(defs),'EXACT_EXTRACTED_PUBLIC_METHODS')
    exec(compile(ast.Module([defs[n] for n in names],type_ignores=[]),'<frozen-public-B74>', 'exec'),env)
    return env


def save(p,obj):
    body=wire(obj)+b'\n'
    check(sum(t.stat().st_size for t in H.rglob('*') if t.is_file())+len(body)<64*MiB,'B74_OUTPUT_BUDGET')
    with p.open('xb') as f:f.write(body)
    return pin(p,body)


def same_math_and_clock(reader,old,new):
    a,b=map(functions,(old,new));changed={n for n in a if ast.dump(a[n])!=ast.dump(b[n])}
    check(changed=={'staged_phase_axis','require_prepared_scope','PreparedCache','real_packet','run_phase'} and
          set(b)-set(a)=={'prepared_metadata'},'EXACT_A84_DIFF_FUNCTIONS')
    for name in ('commit_guard.py','batch_axis.py','runtime_config.json','frozen_a73.py','artificial_fixture.py'):
        check(reader.member(PARENT,name)==reader.member(A84,name),'UNCHANGED_PIN:'+name)
    oldrun,newrun=a['run_phase'],b['run_phase']
    def no_status(node):
        node=deepcopy(node)
        for x in ast.walk(node):
            if isinstance(x,ast.Constant) and x.value in {'A80_THIN_INVOCATION_DONE','A84_THIN_INVOCATION_DONE'}:
                x.value='EXCLUDED_RUN_LOG_LABEL'
        return ast.dump(node)
    check(no_status(oldrun)==no_status(newrun),'EXACT_KERNEL_CALL_AND_OUTPUT_CODE_EXCEPT_DIAGNOSTIC_STAGE_LABEL')
    def refs(n):
        return [ast.dump(x) for x in n.body if isinstance(x,(ast.Assign,ast.Expr)) and any(
            isinstance(v,ast.Attribute) and v.attr in {'references','fromisoformat'} for v in ast.walk(x))]
    check(refs(a['real_packet'])==refs(b['real_packet']),'UNCHANGED_MODEL_CLOCK_REFERENCE_GATE')
    return sorted(changed)


def reject(fn,reason):
    try:fn()
    except ValueError as e:check(reason in str(e),'WRONG_ERROR:'+str(e))
    else:raise AssertionError('EXPECTED_REJECTION:'+reason)


def make_cases(runner,axis,scope_plan,base,rich,io,p,fixture):
    passed=[];findings=[]
    def note(name):passed.append(name)
    plan=deepcopy(scope_plan)
    # Build an independently chosen tiny membership; keep borrowed public
    # clocks as exact control values with two model endpoints and no quotes.
    sc=plan['exact_scope']; clock={m:dict(observation_endpoint=q['observation_endpoint'],
        baseline_B53_at=q['observation_ready_at'],score_at=q['signal_available_at'],
        qualification_model_at=q['qualification_model_clock'],actual_qualification_published_at=None)
        for m,q in sc['scheduled_clocks'].items()}
    months=sorted(clock);members={m:[] for m in months};members[months[0]]=[192,256];members[months[6]]=[192]
    new=axis.make_plan(0,sc['year'],members,clock,sc['source_ids']);scope=new['exact_scope']
    check(len(runner['staged_phase_axis'](new))==183,'OWN_ARTIFICIAL_VALID_EXACT_UNION');note('valid_small_axis_183')
    bad=deepcopy(new);bad['phase_keys']['H1']['microbatches'][0]['native_ids']+=[192]
    reject(lambda:runner['staged_phase_axis'](bad),'DUPLICATE_OR_EMPTY_MICROBATCH_NATIVE_AXIS');note('repeated_native_rejected_before_cache')
    bad=deepcopy(new);bad['phase_keys']['H1']['microbatches'][0]['native_ids']+=[320]
    reject(lambda:runner['staged_phase_axis'](bad),'BOUND_SUBGROUP_KEY_AXIS');note('irrelevant_owner_rejected')
    bad=deepcopy(new);bad['phase_keys']['H1']['microbatches'][0]['native_ids']=[]
    reject(lambda:runner['staged_phase_axis'](bad),'DUPLICATE_OR_EMPTY_MICROBATCH_NATIVE_AXIS');note('empty_microbatch_owner_rejected')

    part=fixture/'parts'/'synthetic.parquet';part.parent.mkdir();link=dict(path=str(part),sha256='1'*64,bytes=1)
    w=dict(path=str(part),cache_row_group=0,day_start='1997-12-31',part_sha256=link['sha256'])
    ix=dict(run_id='B74_ART',accepted_range=['1997-12-31','2025-12-31'],source_carriers={'1:0':dict(start=0,rows=3)},
        natives_without_observations=[],native_coverage_unresolved=[],observations={'192':{'windows':[w]},'256':{'windows':[]}},
        blocking_input_issues=False,base_clock_inconsistency_rows=0,duplicate_native_date_rows=0)
    ix_path=fixture/'native_index.json'; cp=fixture/'input_complete.json';mp=fixture/'INPUT_DATA_MANIFEST.json'
    comp=dict(run_id='B74_ART',bucket=0,observations=3,controls=[dict(path=str(ix_path))],
        natives_without_observations=[],native_coverage_unresolved=[],source_groups=[dict(facts=link)],status='D74_BUCKET_PREPARED_WAIT_INDEPENDENT_INPUT_QA')
    ma=dict(run_id='B74_ART',bucket=0,contract=D74_CONTRACT,schema=D74_SCHEMA,source_body_read_once=True,
        no_fallback_to_source=True,prepared_observation_rows=3,input_complete=dict(path=str(cp)),status=comp['status'])
    bind=runner['require_prepared_scope'];allowed=set()
    reject(lambda:bind(scope,comp,ix,part.parent,allowed),'EXACT_NATIVE_PREPARED');check(not allowed,'FAILED_BIND_NO_PATH');note('empty_window_without_explicit_absence_rejected')
    absent=deepcopy(comp);absent['natives_without_observations']=[256]
    bind(scope,absent,ix,part.parent,allowed);check(allowed=={part},'EXPLICIT_ABSENT_NO_PROVISION');note('explicit_absence_empty_placeholder_accepted')
    missing=deepcopy(ix);del missing['observations']['256'];bind(scope,absent,missing,part.parent,set());note('explicit_absence_no_placeholder_accepted')
    candidate=deepcopy(ix);candidate['observations']['256']['windows']=[dict(w,cache_row_group=1,day_start='2020-01-01')]
    reject(lambda:bind(scope,absent,candidate,part.parent,set()),'EXACT_NATIVE_PREPARED');note('absence_and_nonempty_window_conflict_rejected')
    paths=set();bind(scope,comp,candidate,part.parent,paths);check(paths=={part},'FUTURE_ONLY_NOT_USED');note('future_only_window_empty_for_early_anchor')

    clean=deepcopy(ix);clean['natives_without_observations']=[256]
    def invoke(m,c,i):
        docs={str(mp):m,str(cp):c,str(ix_path):i};runner['verified_small']=lambda _,z:deepcopy(docs[z['path']]);paths=set()
        returned=runner['prepared_metadata'](None,dict(path=str(mp),sha256='f'*64),scope,base,rich,paths)
        check(paths=={part},'EXACT_RICH_PROVISION_PATHS')
        return returned
    check(invoke(ma,absent,clean)[-1].equals(rich,check_metadata=True),'RICH_STORAGE_NOT_BASE');note('d74_actual_metadata_dispatches_rich_schema')
    reject(lambda:invoke(dict(ma,bucket=1),absent,clean),'EXACT_D74_SHARED_FULL_ARROW_CACHE');note('wrong_d74_bucket_rejected')
    reject(lambda:invoke(dict(ma,no_fallback_to_source=False),absent,clean),'EXACT_D74_SHARED_FULL_ARROW_CACHE');note('d74_source_fallback_rejected')
    reject(lambda:invoke(ma,absent,dict(clean,native_coverage_unresolved=[256])),'EXACT_D74_BASE_RUN_INDEX_AND_ABSENCE');note('unresolved_prepared_native_rejected')
    reject(lambda:invoke(ma,absent,dict(clean,source_carriers={'2:0':dict(start=0,rows=3)})),'EXACT_D74_BASE_RUN_INDEX_AND_ABSENCE');note('nonbase_namespace_rejected')
    flagged='D74_BUCKET_PREPARED_WITH_INPUT_ISSUES'
    result=invoke(dict(ma,status=flagged),dict(absent,status=flagged),dict(clean,blocking_input_issues=True,base_clock_inconsistency_rows=1))
    check(result[1]['base_clock_inconsistency_rows']==1,'GENERIC_FLAGGED_COMPLETION_REPRODUCED')
    findings.append(dict(code='A84_D74_GENERIC_FLAGGED_COMPLETION_NOT_REJECTED',
        observation='prepared_metadata accepts a D74 manifest/receipt declaring WITH_INPUT_ISSUES with blocking_input_issues=true and nonzero clock inconsistency when all natives have represented coverage.',
        boundary='This is a generic handoff guard issue. Independently adopted D75 bucket 00 metadata has no such flags; the approved release remains a distinct control.',
        proposed='Judge producer status/explicit issue flags against exact handoff authority; retained field-level unknowns must not be rewritten.'))

    rows=[]
    for j,(ds,opened) in enumerate(((date(2000,1,3),0.),(date(2002,2,1),41.),(date(2016,1,4),49.))):
        stamp=datetime(ds.year,ds.month,ds.day,21,tzinfo=timezone.utc)
        rows.append(dict(native_security_id=192,ticker='ART',date=ds,source_row_id=100+j,source_namespace_id=1,
            original_row_group=0,original_row_offset=100+j,carrier_row_group=0,carrier_row_offset=j,carrier_physical_ordinal=j,
            source_lastupdated_date=ds,field_issue_mask=0,assumed_available_at=stamp,available_at=None,published_at=None,
            high=55.+j,low=32.+j,close=44.+j,closeadj=43.+j,closeunadj=42.+j,volume=0. if j==0 else 100.+j,
            open=opened,open_domain_ready=j!=0,open_purpose_quality_ready=True))
    whole=pa.Table.from_pylist(rows,schema=rich); exact=p.exact_hash(whole)
    # Write independent artificial Parquet using the exact D74 storage schema.
    def setcol(t,k,vals):return t.set_column(t.schema.get_field_index(k),k,pa.array(vals,type=t[k].type))
    dropped=whole.drop(['open'])
    valid=whole.select(base.names).slice(0,2)
    t_cases=[('valid',whole,None),('changed_open_signed_zero',setcol(whole,'open',[-0.,41.,49.]),'EXACT_OWNED_NATIVE_ARROWS'),
        ('changed_future_open',setcol(whole,'open',[0.,41.,50.]),'EXACT_OWNED_NATIVE_ARROWS'),
        ('changed_open_quality',setcol(whole,'open_purpose_quality_ready',[False,True,True]),'EXACT_OWNED_NATIVE_ARROWS'),
        ('removed_open',dropped,'OWNED_CACHE_FOOTER_SCHEMA'),('moved_open',whole.select(['open']+[k for k in whole.column_names if k!='open']),'OWNED_CACHE_FOOTER_SCHEMA'),
        ('wrong_arrow_metadata',whole.replace_schema_metadata({b'artificial':b'drift'}),'OWNED_CACHE_FOOTER_SCHEMA')]
    metrics=[]
    for tag,t,reason in t_cases:
        path=fixture/'parts'/f'{tag}.parquet';pq.write_table(t,path,compression='zstd')
        rec=pin(path,path.read_bytes()); rw=dict(path=str(path),cache_row_group=0,day_start='2000-01-03',
            rows=3,part_sha256=rec['sha256'],hash=exact)
        cache=runner['PreparedCache'](None,io,p,rich,dict(source_groups=[dict(facts=rec)]),dict(observations={'192':{'windows':[rw]}}),path.parent)
        try:
            if reason is None:
                actual=cache.native(192,'2015-12-31')
                check(actual.equals(valid,check_metadata=True) and actual['volume'][0].as_py()==0. and
                    actual['available_at'].null_count==actual['published_at'].null_count==2 and
                    cache.cache_physical_events[0]['excluded_after_native_cap']==1,'POST_VERIFY_PROJECTION_ROLE_VALUES_AND_CLOCKS')
            else:reject(lambda:cache.native(192,'2015-12-31'),reason)
            body=sum(m.counts['body'] for m in cache.meters)
            check((body==0)==(reason=='OWNED_CACHE_FOOTER_SCHEMA'),'WRONG_FULL_SCHEMA_MUST_PRECEDE_BODY')
            if tag.startswith('changed_'):
                check(t.select(base.names).equals(whole.select(base.names),check_metadata=True),'VARIANT_DIFFERS_ONLY_ON_UNPROJECTED_FIELD')
            metrics.append(dict(case=tag,outcome=reason or 'PASS_FULL_HASH_THEN_CLIP_THEN_PROJECT',local_synthetic_body_bytes=body,
                fixture_sha256=rec['sha256'],full_frame_hash=p.exact_hash(t)))
            note('rich_'+tag)
        finally:cache.close()
    return passed,findings,metrics


def prespecify_bucket00(reader,candidates,index,complete):
    """Reuse B71's exact metadata-only sample algorithm and C79/A66 membership."""
    b71raw=reader.member(B71,'freeze_scope.py')
    reuse=extract(b71raw,['scope_keys','choose'],dict(date=date))
    b72raw=reader.member(B72,'audit_axis.py')
    eligibility=extract(b72raw,['independent_sets'],dict(np=np,BytesIO=BytesIO,need=check))
    c79=json.loads(reader.member(C79,'axis_recipe.json'))
    relations=json.loads(reader.member(C79,'batch_summaries_1024.json'))
    _,periods,flags=eligibility['independent_sets'](reader.member(A66,'eligibility_axes.npz'))
    summary={int(r['year']):r for r in relations if r['bucket']==0}
    sources=c79['source_ids'];profiles={};parts={};used_stress={}
    # D74 represents explicit absence without an observation-index entry.
    # The B71 date proxy can use a deliberately empty metadata-only window list
    # only for a native already certified explicitly absent.
    proxy_idx=deepcopy(index)
    for n in index['natives_without_observations']:
        check(str(n) not in proxy_idx['observations'] or not proxy_idx['observations'][str(n)]['windows'],'EXPLICIT_ABSENCE_CONFLICT')
        proxy_idx['observations'].setdefault(str(n),dict(windows=[]))
    group_pins={g['facts']['path']:g['facts'] for g in complete['source_groups']}
    needed_cases={t['year']:t for t in candidates['candidates']}
    check(set(needed_cases)=={2010,2015,2025},'EXACT_A84_BUCKET_00_PROPOSALS')
    for year in sorted(needed_cases):
        c=needed_cases[year];a=json.loads(reader.member(A84,f'bucket00_{year}_plan.json'));scope=a['exact_scope']
        month_ids=[k for k in periods if k.startswith(str(year))]
        membership={k:sorted(n for n in flags['eligible'][periods.index(k)] if n%64==0) for k in month_ids}
        clocks={k:c79['clocks'][k] for k in month_ids}
        keys=reuse['scope_keys'](membership,sources);h=digest(wire(keys))
        check(scope['membership']==membership and scope['source_ids']==sources and scope['bucket']==0 and
              scope['canonical_keys_sha256']==summary[year]['canonical_key_sha256']==c['release_fields']['batch_key_sha256']==h and
              len(keys)==scope['keys']==summary[year]['output_rows']==c['expected_keys'], 'EXACT_INDEPENDENT_BUCKET00_TARGET_AXIS')
        pick={};by_month={};needs={};fallbacks=[]
        for k,elig in membership.items():
            check(all(str(n) in proxy_idx['observations'] for n in elig) and elig,'D74_CANONICAL_TARGET_METADATA_PRESENT')
            trans=flags['transition'][periods.index(k)]
            end=clocks[k]['observation_endpoint']
            at=lambda n:reuse['choose'](k,n,proxy_idx,trans,end)
            high_priority=lambda q:(not q['transition'],q['endpoint_evidence']!='OUTSIDE_ALL_OBSERVED_WINDOWS',
                                     q['elapsed_calendar_span_days'],q['native'])
            baseline=at(elig[0]);choices=[at(n) for n in elig[1:] if n not in used_stress]
            stress=min(choices,key=high_priority) if choices else None
            if stress is not None:used_stress[stress['native']]=k
            else:fallbacks.append(k)
            modes=[baseline]+([stress] if stress else [])
            by_month[k]=[q['native'] for q in modes]
            pick[k]=dict(observation_endpoint=end,score_at=clocks[k]['score_at'],control=baseline,stress=stress)
            for q in modes:needs[q['native']]=max(needs.get(q['native'],'1997-12-31'),end)
        sampled=reuse['scope_keys'](by_month,sources)
        seek={}
        for n,cap in needs.items():
            for w in proxy_idx['observations'][str(n)]['windows']:
                if w['day_start']>cap:continue
                f=w['path'];key=(f,w['cache_row_group']);check(key not in seek and w['part_sha256']==group_pins[f]['sha256'],
                    'EXACT_PREDECLARED_NATIVE_RG_SELECTION')
                seek[key]=dict(native=n,cap=cap,rows_before_clipping=w['rows'],frame_hash=w['hash'],
                              row_group=w['cache_row_group'],source_group=w['source_group'])
        for path in sorted({k[0] for k in seek}):
            entries=[v for (q,g),v in sorted(seek.items()) if q==path]
            parts.setdefault(year,[]).append(dict(pin=group_pins[path],exact_row_groups=entries))
        read_bytes=sum(m['pin']['bytes'] for m in parts[year])
        profiles[year]=dict(year=year,full_keys=len(keys),full_key_sha256=h,security_months=len(keys)//61,
            sample_keys=len(sampled),sample_keys_sha256=digest(wire(sampled)),sample=sampled,picks=pick,
            missing_second_slots=fallbacks,reference_monthly_axes=clocks,selected_native_caps=needs,narrow_read_rows_bound=sum(v['rows_before_clipping'] for v in seek.values()),
            narrow_read_groups=len(seek),exact_parts=parts[year],cache_encoded_bytes_if_opened_once=read_bytes)
        check(read_bytes<=80*MiB and len(sampled)==61*(24-len(fallbacks)),'EXACT_BUCKET00_BOUNDED_ORACLE_PLANNING')
    return dict(status='BUCKET00_PUBLIC_METADATA_ONLY_SAMPLE_PLAN',bucket=0,first_batch_proposed=2010,
        first_batch_reason='Chronologically first of the three A84 pinned candidate batch axes; not chosen from prices or outcomes.',
        years=profiles,source_ids=sources,subsequent_years_require_separate_actual_scope=True,effect_calls=0,
        original_prices_opened=0,D75_prepared_payload_opens=0,formula_calls=0,
        method='B71 frozen choose/scope_keys unchanged. Per month lowest eligible native; globally unused stress native by transition, confirmed archive-window absence, shortest elapsed prefix span, native ID. Unknown interior remains unknown. Preserve unfilled seats if any. Do not select using price, status or outcome.',
        full_archive_manifest_sha256=D75_PIN,authority='D75 structure-only acceptance, A66/C79 and A84 control receipts',
        future_execution={'read':'After exact authorization, de-duplicate selected part pins for adopted years. Read each once, SHA and Arrow in same verified buffer, only selected native row groups. Decode and hash all 37 fields BEFORE clipping and projecting A68 MONTH61 roles. Plan maintains exact row group hash and endpoint. Three version-pinned public references in complete. Source quotes and other buckets excluded.',
          'calculation':'Keep B71 C76 oracle bootstrap, exact ratio hex representation, tolerance abs=1e-12/rel=1e-10, dependency wire and role checks. Build own checkpoint from verified rich rows with all physical coordinates, quality and actual/assumed times, one maximum native prefix shared then independently cap each anchor. Adapt only D74 metadata and per-run keys; named timeline modeled next close and score plus one second.',
          'acceptance':'Persist sample scopes and SHA before first value read, independently complete each sample state/value/dependency plus readback digest. Validate exact run-specific output later. No label, scoring, IC or test of efficacy.'})


def main():
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    read=Reads()
    a84=read.member(A84,'thinrunner.py');old=read.member(PARENT,'thinrunner.py')
    delta=same_math_and_clock(read,old,a84)
    io=load_module('_b74_a66_io',A66/'local_io.py',read.member(A66,'local_io.py'))
    p=load_module('_b74_a68_projection',A68/'projection_domain.py',read.member(A68,'projection_domain.py'))
    axis=load_module('_b74_a84_axis',A84/'batch_axis.py',read.member(A84,'batch_axis.py'))
    d74=json.loads(read.member(D74,'prepared_contract.json'))
    storage=d74['storage']
    rich=pa.schema([*p.SCHEMA,('open',pa.float64()),('open_purpose_quality_ready',pa.bool_()),('open_domain_ready',pa.bool_())])
    check(storage['manifest_contract']==D74_CONTRACT and storage['declared_arrow_schema']==D74_SCHEMA and
          [{'name':f.name,'type':str(f.type),'nullable':f.nullable} for f in rich]==storage['exact_schema'] and len(rich)==37,
          'EXACT_D74_FULL_37_FIELD_ARROW_SCHEMA')
    names=['expiry','staged_phase_axis','native_endpoints','require_prepared_scope','prepared_metadata','PreparedCache','verified_small']
    env=extract(a84,names,dict(globals(),need=check,sha=digest,canonical=wire,OVERLAY_IDS={641563,641950},
        OWNED_FOOTER_CAP=64*MiB,CAP=dict(encoded_plus_arrow=256*MiB)))
    exec_receipt=json.loads(read.member(A84,'execution_receipt.json'))
    handoff=read.json(D75/'consumer_handoff.json',exec_receipt['D75_handoff'])
    ctl=CTL/'D75共享缓存结构质量与时钟中控独验_v1.json'
    accepted=read.json(ctl,exec_receipt['D75_controller_structure_only'])
    check(accepted['status']=='PASS_PREPARED_CACHE_STRUCTURE_FIELD_QUALITY_AND_MODEL_CLOCK_ONLY' and not accepted['efficacy'] and
          not accepted['factor_consumer_integration_accepted'],'EXACT_D75_STRUCTURE_ONLY_BOUNDARY')
    ma=handoff['cache_manifest'];check(ma['sha256']==D75_PIN,'D75_EXACT_INDEPENDENT_PROJECTION_PIN')
    manifest=read.json(ma['path'],ma)
    cp=manifest['input_complete'];complete=read.json(cp['path'],cp)
    idx_ref=next(k for k in complete['controls'] if Path(k['path']).name=='native_index.json');idx=read.json(idx_ref['path'],idx_ref)
    check(manifest['run_id']==complete['run_id']==idx['run_id'] and complete['observations']==704361 and
          not idx['blocking_input_issues'] and not idx['base_clock_inconsistency_rows'] and not idx['duplicate_native_date_rows'] and
          not idx['unknown_assumed_clocks'],'D75_Issue_Remains_Outside_Bound_Fixture')
    plan=json.loads(read.member(A84,'bucket00_2010_plan.json'))
    allowed=set()
    # Call the unchanged dispatch with actual three frozen control objects;
    # the substituted reader exposes only this pinned metadata, never a data file.
    control_docs={ma['path']:manifest,cp['path']:complete,idx_ref['path']:idx}
    env['verified_small']=lambda _,r:deepcopy(control_docs[r['path']])
    cm,index,root,schema=env['prepared_metadata'](None,ma,plan['exact_scope'],p.SCHEMA,rich,allowed)
    check(schema.equals(rich,check_metadata=True) and root==Path(cp['path']).parent/'parts' and cm==complete and index==idx and len(allowed)==12,
          'ACTUAL_D75_PUBLIC_CONTROL_TO_RICH_DISPATCH')
    with TemporaryDirectory(prefix='artificial_only_',dir=H) as name:
        passed,findings,metrics=make_cases(env,axis,plan,p.SCHEMA,rich,io,p,Path(name))
    candidates=json.loads(read.member(A84,'bucket00_candidates.json'))
    sample=prespecify_bucket00(read,candidates,idx,complete)
    samplepin=save(H/'bucket00_selection_plan.json',sample)
    report=dict(status='PUBLIC_AND_ARTIFICIAL_PASS_FOR_SPECIFIC_D75_CONTROL_WITH_GENERIC_FINDING',pid=os.getpid(),
      A84_manifest=PINS[A84],D74_manifest=PINS[D74],D75_prepared_manifest=D75_PIN,
      engine_unchanged_except_invocation_log_label=True,A84_changed_public_functions=delta,
      unchanged_clock_formula_and_axis_binding=True,storage_columns=len(rich),projected_roles=len(p.SCHEMA),
      tests=passed,rich_variants=metrics,actual_D75_metadata_only={'files':len(allowed),'rows_declared':cm['observations'],
      'blocking_input_issues':idx['blocking_input_issues']},generic_findings=findings,
      control_bytes=read.bytes,control_reads=list(read.events.values()),peak_rss_bytes=rss(),plan=samplepin,
      frame_source='New independently fabricated Arrow rows in exclusive temporary directory; no producer fixture values used',
      scope_limit='B73 not changed; 2025 bucket08 qualification transition month omitted from original numeric sample',
      raw_source_or_D75_quote_payload_opens=0,real_factor_calculations=0,labels_IC_effects=0)
    save(H/'audit_result.json',report)
    print(json.dumps({k:report[k] for k in ('status','pid','storage_columns','projected_roles','tests','generic_findings','control_bytes','peak_rss_bytes')},ensure_ascii=False),flush=True)
    print(json.dumps({y:{k:d[k] for k in ('full_keys','sample_keys','sample_keys_sha256','narrow_read_groups','cache_encoded_bytes_if_opened_once')} for y,d in sample['years'].items()},ensure_ascii=False),flush=True)


if __name__=='__main__':main()
