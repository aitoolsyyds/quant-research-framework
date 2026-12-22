"""Independent metadata audit; no A80 real-result or prepared quote body reads."""
from collections import Counter, defaultdict
from copy import deepcopy
from datetime import date, timedelta
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from types import ModuleType, SimpleNamespace
import ast
import json
import os
import resource
import shutil
import sys
from tempfile import TemporaryDirectory

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

H=Path(__file__).resolve().parent
N=H.parent
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
A66=N/'A_正式月度61网格与列式原型_v66'
C79=N/'C_正式MONTH61资格批次轴_v79'
A73=N/'A_首完整桶年共享输入与薄接入_v73'
A78=N/'A_首桶核算资源修复_v78'
A80=N/'A_MONTH61跨桶年参数化复用_v80'
B71=N/'B_跨期独立预期_2015_2025_v71'
PINS={A66:'ea8acad0e6ca15c2c8b1875cc475408ab9f04a1b45f2241a1be70dae57d05b28',
      C79:'7368e59f9cb616800d51b472b92df0f9ed08526686064d7dcec1567d65d2c82e',
      A78:'4a5e7242ea8ee77625af346901475ff5c240e1efa3e9fc17121314e46186b3da',
      A80:'a254aa31b7f59a67b00f36f45fae8d62a9f4ee51650d5e988a0f735380dfbd97',
      B71:'028886b8924165630b89b77d2041b0bbf4b5e0435d44d371c4f4fb5873143d42'}
INPUT='8305bca727f68bd519950a100f3601ee13b194d96ebf789beb1898094bbb1e29'
READY='b4b584781f8dae53c9812044c27443032426d6ad38061c7b2f414c5f8bc9a990'
RELEASE={2015:'a54e9641966f339764e64a7fdc8c2ae46e9580adcc36c27888427b60caf86065',
         2025:'791a298d9a636dfea02533f252f5d35e12022830c81bccf6196399e6d587693e'}
MIB=1<<20


def need(ok,reason):
    if not ok:raise ValueError(reason)


def wire(x):return json.dumps(x,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()

def digest(b):return sha256(b).hexdigest()

def rss():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


class Control:
    def __init__(self):self.raw={};self.events=[];self.bytes=0
    def get(self,p,ref):
        p=Path(p);need(p.is_absolute() and p.resolve()==p and not p.is_relative_to(A80/'run_bucket08_2015_a80') and
            not p.is_relative_to(A80/'run_bucket08_2025_a80') and 'dependency_windows' not in p.name,'ONLY_FROZEN_CONTROL_PATH')
        s=ref if isinstance(ref,str) else ref['sha256'];n=p.stat().st_size
        need(isinstance(ref,str) or (n==ref['bytes'] and ('path' not in ref or ref['path']==str(p))),'EXACT_CONTROL_SIZE_AND_PATH')
        if p in self.raw:
            old,b=self.raw[p];need(old==s,'CONTROL_PIN_CONFLICT');return b
        need(self.bytes+n<=64*MIB and rss()<1024*MIB,'CONTROL_OR_RSS_CAP')
        b=p.read_bytes();need(len(b)==n and digest(b)==s,'FROZEN_CONTROL_PIN:'+p.name)
        self.raw[p]=(s,b);self.events.append(dict(path=str(p),bytes=n,sha256=s));self.bytes+=n
        return b
    def json(self,p,ref):return json.loads(self.get(p,ref))


def listing(doc):
    x=doc.get('files') or doc['members']
    return x if isinstance(x,dict) else {r.get('relative_path') or Path(r['path']).name:r for r in x}


def manifest(c,root):return listing(c.json(root/'delivery_manifest.json',PINS[root]))


def loaded_module(name,p,body):
    m=ModuleType(name);m.__file__=str(p);sys.modules[name]=m
    exec(compile(body,str(p),'exec'),vars(m));return m


def independent_sets(raw):
    with np.load(BytesIO(raw),allow_pickle=False) as f:
        ids=f['ids'];p=f['periods'].tolist()
        need(ids.dtype==np.int64 and len(ids)==21052 and np.all(ids[1:]>ids[:-1]),'A66_EXACT_NATIVE_AXIS')
        need(p==[f'{y}{m:02d}' for y in range(2010,2026) for m in range(1,13)],'A66_ALL_192_MONTHS')
        aligned={}
        for nm in ('eligible','unknown','paired','transition'):
            a=f['next_session_'+nm]
            need(a.dtype==np.uint8 and a.shape==(192,2632),'A66_PACKED_LAYOUT')
            bits=np.unpackbits(a,axis=1,bitorder='little');need(not bits[:,len(ids):].any(),'A66_ZERO_PADDING')
            aligned[nm]=[set(ids[np.flatnonzero(row[:len(ids)])].tolist()) for row in bits]
        return ids.tolist(),p,aligned


def key_array(members,sources):
    return sorted((p,n,s,'raw') for p,ns in members.items() for n in ns for s in sources)


def part_digest(members,source_wire):
    hash_data=sha256(b'[')
    first=True
    for period,ns in sorted(members.items()):
        for n in sorted(ns):
            prefix=b'['+wire(period)+b','+str(n).encode()+b','
            chunk=b','.join(prefix+suffix for suffix in source_wire)
            if not first:hash_data.update(b',')
            hash_data.update(chunk);first=False
    hash_data.update(b']')
    return hash_data.hexdigest()


def rebuild_grid(c):
    c79=manifest(c,C79);a66=manifest(c,A66)
    recipe=c.json(C79/'axis_recipe.json',c79['axis_recipe.json'])
    rows=c.json(C79/'batch_summaries_1024.json',c79['batch_summaries_1024.json'])
    ids,months,flags=independent_sets(c.get(A66/'eligibility_axes.npz',a66['eligibility_axes.npz']))
    bases={b:{x for x in ids if x%64==b} for b in range(64)}
    by={(r['bucket'],int(r['year'])):r for r in rows}
    need(len(rows)==len(by)==1024 and set(by)=={(b,y) for y in range(2010,2026) for b in range(64)},'EXACT_1024_BUCKETS_YEARS')
    sources=recipe['source_ids'];need(len(sources)==61 and list(sources)==sorted(set(sources)),'FROZEN_SOURCE_IDS')
    source_wire=[wire(s)+b',"raw"]' for s in sources]
    selected={(8,2015),(8,2025)};demand={};totals=Counter();cases=[]
    global_eligible=set();overlays={641563,641950}
    for (b,y),row in sorted(by.items()):
        counts=Counter();quarter={};seen=set()
        for i in range(12*(y-2010),12*(y-2010)+12):
            p=months[i];e=flags['eligible'][i]&bases[b];u=flags['unknown'][i]&bases[b]
            need(not e&u,'UNKNOWN_AND_ELIGIBLE_DISJOINT')
            paired=e&flags['paired'][i]
            ov=e&overlays
            observed=dict(eligible=len(e),unknown=len(u),candidate_security_months=len(bases[b]),
                known_not_eligible=len(bases[b])-len(u)-len(e),paired_conditional=len(paired),
                assumption_based_conditional=len(e-paired),transition_uncertain_among_eligible=len(e&flags['transition'][i]),
                typed_base_eligible=len(e-ov),overlay_eligible=len(ov),strict_known_at=0)
            need(observed==row['months'][p],f'C79_MONTHLY_STATUS_PARTITION:{b}:{p}')
            counts.update(observed);seen.update(e);quarter[p]=sorted(e)
        total=counts['eligible'];h=part_digest(quarter,source_wire)
        need(h==row['canonical_key_sha256'] and len(seen)==row['unique_native_this_year'] and counts==row['qualification_classes'] and
            (total,56*total,5*total,61*total)==tuple(row[k] for k in ('eligible_security_months','month56_rows','reference5_rows','output_rows')),
            f'C79_FULL_KEY_DIGEST_OR_TOTAL:{b}:{y}')
        global_eligible.update(seen);totals.update(counts)
        if (b,y) in selected:
            demand[y]=(quarter,{p:recipe['clocks'][p] for p in quarter})
            cases.append(dict(bucket=b,year=y,eligible_security_months=total,unique_native=len(seen),sha256=h,keys=61*total))
    need(totals['eligible']==489677 and totals['unknown']==68304 and len(global_eligible)==6075 and
         totals['eligible']*61==recipe['global_denominator']['keys']==29870297,'GLOBAL_EXACT_RESULT_DENOMINATOR')
    return sources,demand,dict(all_batch_hashes=1024,totals=dict(totals),unique_eligible_natives=len(global_eligible),
                               full_keys=29870297,selected=cases)


def pure_runner(raw,axis,root):
    names={'expiry','staged_phase_axis','native_endpoints','require_prepared_scope','PreparedCache','concrete_target'}
    seq=[s for s in ast.parse(raw).body if isinstance(s,(ast.FunctionDef,ast.ClassDef)) and s.name in names]
    need({s.name for s in seq}==names,'EXACT_A80_SLICED_PURE_ENTRYPOINTS')
    from contextlib import ExitStack
    env=dict(globals(),canonical=wire,sha=digest,HERE=root,OVERLAY_IDS={641563,641950},ExitStack=ExitStack,
        stat=lambda p:(p.stat().st_dev,p.stat().st_ino,p.stat().st_size,p.stat().st_mtime_ns),
        CAP=dict(encoded_plus_arrow=256*MIB))
    exec(compile(ast.Module(seq,type_ignores=[]),'<pinned A80 public functions>','exec'),env)
    return env


def verify_plan(axis,entered,sources,membership,clocks):
    s=entered['exact_scope'];year=s['year'];bucket=s['bucket'];full=key_array(membership,sources)
    need(s['membership']==membership and s['source_ids']==sources and s['keys']==len(full) and
         s['canonical_keys_sha256']==digest(wire(full)) and axis['staged_phase_axis'](entered)==full,'EXACT_ENTERED_SCOPE')
    for p,row in s['scheduled_clocks'].items():
        source=clocks[p]
        need(row==dict(observation_endpoint=source['observation_endpoint'],observation_ready_at=source['baseline_B53_at'],
                 signal_available_at=source['score_at'],qualification_model_clock=source['qualification_model_at']),
                 'EXACT_OBSERVATION_VS_QUALIFICATION_CLOCKS')
    union=set();receipts={}
    for phase,positions in (('H1',slice(0,6)),('H2',slice(6,12))):
        p=entered['phase_keys'][phase];month=sorted(membership)[positions]
        need(p['periods']==month,'CANONICAL_H1_H2_PARTITION')
        within=set();owners=set();size=[]
        for expected_number,b in enumerate(p['microbatches'],1):
            ns=b['native_ids'];subset={k for k in full if k[0] in month and k[1] in ns}
            need(ns==sorted(set(ns)) and set(ns)=={k[1] for k in subset} and not owners&set(ns) and not within&subset and
                0<len(subset)==b['keys']<=2048 and b['sequence']==expected_number and digest(wire(sorted(subset)))==b['expected_canonical_key_sha256'],
                'BOUNDED_MICROBATCH_COORDINATES')
            within.update(subset);owners.update(ns);size.append(len(subset))
        need(within=={k for k in full if k[0] in month} and not union&within and len(within)==p['keys'] and
             digest(wire(sorted(within)))==p['key_sha256'],'INDEPENDENT_PHASE_KEY_UNION')
        union.update(within);receipts[phase]=dict(parts=len(size),max_keys=max(size,default=0),keys=len(within))
    need(union==set(full) and all(n%64==bucket for _,n,_,_ in full),'INDEPENDENT_FULL_UNION')
    caps=axis['native_endpoints'](s)
    need(caps=={n:max(clocks[p]['observation_endpoint'] for p,ns in membership.items() if n in ns)
               for n in {k[1] for k in full}},'LATEST_NATIVE_SCHEDULED_CAP')
    return receipts,caps


def stable_core(old,new):
    # Bytecode-independent comparisons of complete Python AST bodies.
    def nodes(raw):
        return {n.name:n for n in ast.parse(raw).body if isinstance(n,(ast.FunctionDef,ast.ClassDef))}
    a,b=map(nodes,(old,new))
    exact=[n for n in ('expiry','staged_phase_axis','native_coords','settings_from_A72','write_table','decoded_microbatch',
                        'concrete_target','comparison_projection') if n in a and n in b and ast.dump(a[n])==ast.dump(b[n])]
    need(set(exact)=={'expiry','staged_phase_axis','native_coords','write_table','decoded_microbatch','concrete_target','comparison_projection'},
         'DIFF_REVIEW_EXACT_SCOPE_AND_ENCODING_PRIMITIVES')
    def call_set(tree,owner,method):
        return sorted(ast.dump(x) for x in ast.walk(tree) if isinstance(x,ast.Call) and
            isinstance(x.func,ast.Attribute) and isinstance(x.func.value,ast.Name) and x.func.value.id==owner and x.func.attr==method)
    need(call_set(a['run_phase'],'engine','calculate')==call_set(b['run_phase'],'engine','calculate') and
        len(call_set(b['run_phase'],'engine','calculate'))==1,'UNCHANGED_FLOAT_KERNEL_INVOCATION')
    return exact


def exercise(impl,axis,sources,known_clocks):
    good=[]
    findings=[]
    def reject(name,fn,text):
        try:fn()
        except ValueError as exc:need(text in str(exc),f'WRONG_REJECTION:{name}:{exc}')
        else:raise AssertionError(name)
        good.append(name)
    with TemporaryDirectory(prefix='artificial_',dir=H) as temporary:
        owned=Path(temporary)
        p=owned/'artificial.parquet';p.write_bytes(b'ARTIFICIAL_METADATA_ONLY_STUB')
        file=dict(path=str(p),bytes=p.stat().st_size,sha256='a'*64)
        clocks_by_year={2015:known_clocks[2015][1],2025:known_clocks[2025][1]}
        plans={}
        for b,y in ((8,2015),(16,2025)):
            clocks=clocks_by_year[y]
            members={m:[] for m in clocks};first,last=sorted(clocks)[0],sorted(clocks)[-1]
            members[first]=[b,b+64];members[last]=[b+64]
            example=axis.make_plan(b,y,members,clocks,sources)
            result,caps=verify_plan(impl,example,sources,members,clocks)
            need(sum(x['keys'] for x in result.values())==183 and caps[b]==clocks[first]['observation_endpoint'] and
                 caps[b+64]==clocks[last]['observation_endpoint'],'ARTIFICIAL_MIXED_PER_NATIVE_CAPS')
            plans[b,y]=example
            good.append(f'actual_A80_axis_small_{b}_{y}')
        demo=plans[8,2015]; scope=demo['exact_scope'];clocks=clocks_by_year[2015];m=scope['membership']; first=sorted(m)[0]
        reject('wrong_bucket',lambda:axis.make_plan(9,2015,m,clocks,sources),'EXACT_BUCKET_MEMBERSHIP')
        reject('wrong_year',lambda:axis.make_plan(8,2025,m,clocks,sources),'EXACT_YEAR_MONTHS')
        duplicate=deepcopy(m);duplicate[first]=[8,8,72]
        reject('duplicate_native_membership',lambda:axis.make_plan(8,2015,duplicate,clocks,sources),'EXACT_BUCKET_MEMBERSHIP')
        wrong_clock=deepcopy(clocks);wrong_clock[first]['qualification_model_at']=wrong_clock[first]['baseline_B53_at']
        reject('wrong_conditional_clock',lambda:axis.make_plan(8,2015,m,wrong_clock,sources),'EXACT_CONDITIONAL_CLOCKS')
        bad=deepcopy(demo);bad['phase_keys']['H2']['periods']=bad['phase_keys']['H1']['periods']
        reject('overlapping_or_wrong_phase_axis',lambda:impl['staged_phase_axis'](bad),'BOUND_SUBGROUP_KEY_AXIS')
        windows=lambda g:dict(path=str(p),cache_row_group=g,day_start='1997-12-31',part_sha256=file['sha256'])
        complete=dict(run_id='artificial',source_groups=[dict(facts=file)],natives_without_observations=[])
        index=dict(run_id='artificial',accepted_range=['1997-12-31','2025-12-31'],
                   observations={'8':{'windows':[windows(0)]},'72':{'windows':[windows(1)]}})
        union=set();bind=impl['require_prepared_scope'];bind(scope,complete,index,owned,union)
        need(union=={p},'VALID_ARTIFICIAL_CACHE_METADATA');good.append('prepared_scope_valid')
        missing=deepcopy(index);missing['observations'].pop('72')
        reject('missing_target_native',lambda:bind(scope,complete,missing,owned,set()),'EXACT_NATIVE_PREPARED')
        bad=deepcopy(index);bad['observations']['72']['windows'][0]['part_sha256']='b'*64
        reject('wrong_cache_pin',lambda:bind(scope,complete,bad,owned,set()),'PREPARED_WINDOW_OWNER_AND_PIN')
        bad=deepcopy(index);bad['accepted_range'][1]='2015-10-01'
        reject('insufficient_cache_end',lambda:bind(scope,complete,bad,owned,set()),'COMPLETE_BATCH_WARMUP_RANGE')
        absent=dict(complete,natives_without_observations=[72]);bind(scope,absent,missing,owned,set());good.append('explicit_absence_without_observation_entry')
        emptied=deepcopy(index);emptied['observations']['72']['windows']=[]
        bind(scope,complete,emptied,owned,set())
        findings.append(dict(case='unconfirmed_empty_windows_pass_preflight',classification='FUTURE_GENERIC_PREPARED_HANDOFF_GAP',
            actual='Empty windows accepted even without explicit absence',expected='An observed native with no windows should require explicit absence or a positive bound index',
            outside_current_data='Both released real batches were independently checked to have a nonempty indexed prefix per target native.'))
        reject('explicit_absent_indexed_empty_collision',lambda:bind(scope,absent,emptied,owned,set()),'EXACT_NATIVE_PREPARED')
        findings.append(dict(case='explicit_absence_with_placeholder_entry_rejected',classification='FUTURE_GENERIC_PREPARED_ENCODING_LIMIT',
            actual='A73-style observation placeholder plus explicit absence is rejected',expected='Use one unambiguous representation in future prepared manifests, or validate explicit empty placeholders',
            outside_current_data='No released target intersects the A73 no-observation candidate IDs.'))
        overlap=deepcopy(demo);overlap['phase_keys']['H1']['microbatches'][0]['native_ids'].append(8)
        need(impl['staged_phase_axis'](overlap)==key_array(m,sources),'DUPLICATE_INNER_NATIVE_REPRODUCED')
        findings.append(dict(case='duplicate_native_id_inside_single_node_not_rejected_at_stage',classification='FUTURE_PLAN_PREFLIGHT_LIMIT',
            actual='Key set collapses repeated native before the runtime duplicate-coordinate check',
            expected='Reject duplicate native in each node at initial axis validation; runtime still guards repeated coordinates',
            outside_current_data='No duplicate phase owner or repeated inner native across 38 actual production-plan nodes.'))
        # Run the actual A80 cache slicing method against in-memory Arrow. I/O
        # range and typed hash endpoints are stubs; no real cache is supplied.
        names=['native_security_id','date']; schema=pa.schema([('native_security_id',pa.int64()),('date',pa.date32())])
        start=date(2000,1,1)
        dates=[start+timedelta(days=i) for i in range(7401)]
        def cache_for(days):
            table=pa.Table.from_arrays([pa.array([8]*len(days),type=pa.int64()),pa.array(days,type=pa.date32())],schema=schema)
            r=dict(windows(0),rows=len(days),hash='artificial-tuple-hash')
            idx={'observations':{'8':{'windows':[r]}}}
            h=impl['PreparedCache'](None,SimpleNamespace(chunk=lambda rg,k,i,footer:(i,i+1,0)),
                   SimpleNamespace(SCHEMA=schema,exact_hash=lambda _:r['hash']),schema,complete,idx,owned)
            meter=SimpleNamespace(counts={'body':0},enable_body=lambda rs:None)
            def rows(_):meter.counts['body']+=len(names);return table
            h.owned_file=lambda *_:(dict(meter=meter,metadata=SimpleNamespace(row_group=lambda _:None),
                                            file=SimpleNamespace(read_row_group=lambda rg,use_threads:rows(rg)),footer=None),0)
            return h
        cache=cache_for(dates)
        clipped=cache.native(8,dates[-2].isoformat())
        need(len(clipped)==7400 and clipped['date'][-1].as_py()==dates[-2] and
             cache.cache_physical_events[0]['excluded_after_native_cap']==1,'ACTUAL_PREPARED_CACHE_BEFORE_7400_CAP')
        good.append('future_input_clipped_before_7400_guard')
        reject('7401_observations_rejected',lambda:cache_for(dates).native(8,dates[-1].isoformat()),'UNIQUE_DATED_NATIVE_HISTORY')
        reject('duplicate_history_dates_rejected',lambda:cache_for(dates[:10]+dates[9:10]).native(8,dates[-1].isoformat()),'UNIQUE_DATED_NATIVE_HISTORY')
    return good,findings


def main():
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    c=Control()
    a80=manifest(c,A80);a78=manifest(c,A78);b71=manifest(c,B71)
    old=c.get(A78/'thinrunner.py',a78['thinrunner.py']);new=c.get(A80/'thinrunner.py',a80['thinrunner.py'])
    earlier_config=c.get(A78/'runtime_config.json',a78['runtime_config.json'])
    need(earlier_config==c.get(A80/'runtime_config.json',a80['runtime_config.json']),'SAME_2G_RESOURCE_PROFILE')
    axis_module=loaded_module('_b72_a80_axis',A80/'batch_axis.py',c.get(A80/'batch_axis.py',a80['batch_axis.py']))
    c.get(A80/'commit_guard.py',a80['commit_guard.py'])
    sources,demand,receipt=rebuild_grid(c)
    runner=pure_runner(new,axis_module,A80)
    exact=stable_core(old,new)
    b71ready=c.json(B71/'EXPECTED_READY.json',dict(bytes=2986,sha256=READY))
    b71selection=c.json(B71/'prespecified_scope.json',b71['prespecified_scope.json'])
    need(b71ready['sample_count']==2928 and b71ready['efficacy']==0 and b71ready['A80_results_opened']==0,'ONLY_PREDECLARED_B71_INDEPENDENT_ORACLE')
    a73m=c.json(A73/'INPUT_DATA_MANIFEST.json',dict(bytes=21764,sha256=INPUT))
    a73=listing(a73m);p=A73/'bucket08_input_v1'
    comp=c.json(p/'INPUT_COMPLETE.json',a73['bucket08_input_v1/INPUT_COMPLETE.json'])
    idx=c.json(p/'native_index.json',a73['bucket08_input_v1/native_index.json'])
    acceptance={}
    for y,(membership,clocks) in demand.items():
        rel=CTL/f'A80桶08_{y}因子值实际核算放行_v1.json'
        r=c.json(rel,RELEASE[y]);pn=f'bucket08_{y}_plan.json'
        plan=c.json(A80/pn,a80[pn]);candidate=axis_module.formal_plan(8,y,axis_module.authority()) if False else axis_module.make_plan(8,y,membership,clocks,sources)
        need(all(plan[k]==v for k,v in candidate.items()) and r['batch_plan']=={k:a80[pn][k] for k in ('path','bytes','sha256')},
             'FROZEN_PLAN_EQUALS_A80_PUBLIC_CODE_ON_INDEPENDENT_AXIS')
        need(r['bucket']==8 and r['year']==y and r['expected_keys']==b71ready['years'][str(y)]['full_keys'] and
             r['batch_key_sha256']==b71ready['years'][str(y)]['full_key_sha256'] and r['independent_expectations_sha256']==READY and
             r['prepared_manifest']['sha256']==INPUT and r['launcher_sha256']==digest(new) and
             r['batch_axis_code_sha256']==a80['batch_axis.py']['sha256'] and r['verifier_sha256']==a80['commit_guard.py']['sha256'] and
             r['runtime_config_sha256']==digest(earlier_config) and r['efficacy_started'] is False,'EXACT_RUN_ADOPTION_BINDINGS')
        phases,caps=verify_plan(runner,plan,sources,membership,clocks)
        require_sample=b71selection['years'][str(y)]
        fullkeys=set(key_array(membership,sources));sm=set(map(tuple,require_sample['sample']))
        need(len(sm)==1464 and sm<=fullkeys and digest(wire(sorted(sm)))==b71ready['years'][str(y)]['sample_key_sha256'],'EXACT_B71_ANCHOR_KEYS')
        need(not set(caps)&set(comp['natives_without_observations']) and all(
            idx['observations'][str(n)]['observations']>0 and any(w['day_start']<=cap for w in idx['observations'][str(n)]['windows'])
            for n,cap in caps.items()),'NO_GENERIC_ABSENCE_FINDING_IN_RELEASED_TARGETS')
        allowed=set();runner['require_prepared_scope'](plan['exact_scope'],comp,idx,p/'parts',allowed)
        counts=Counter()
        for n,cap in caps.items():
            for w in idx['observations'][str(n)]['windows']:
                if w['day_start']<=cap:counts[n]+=w['rows']
        need(all(0<x<7400 for x in counts.values()) and counts.keys()==caps.keys(),'NO_POSSIBLE_FULL_GROUP_ROWS_ABOVE_CAP')
        acceptance[str(y)]=dict(phases=phases,exact_target_natives=len(caps),allowed_cache_files=len(allowed),
            max_preclip_index_rows_upper_bound=max(counts.values()),plan_sha=r['batch_plan']['sha256'],
            independent_keys=1464,nonbinding_producer_suggested_keys=plan['independent_sample']['keys'],
            result_read_permission=False)
    good,findings=exercise(runner,axis_module,sources,demand)
    report=dict(status='A80_RELEASED_AXIS_CONTROL_QA_WITH_GENERIC_FINDINGS',pid=os.getpid(),grid=receipt,year_acceptance=acceptance,
        code=dict(unchanged_selected_AST=exact,unchanged_engine_call=True,settings_change='A72 approved bundle requires cross-year codec option equality',
                additional_runtime_changes=['per-run output accounting','input path / namespace and commit profile binding'],
                frozen_A78=PINS[A78],frozen_A80=PINS[A80]),artificial_passes=good,generic_findings=findings,
        evidence=list(c.events),control_bytes=c.bytes,peak_rss_bytes=rss(),real_prepared_payload_opens=0,real_result_opens=0,efficacy=0)
    (H/'axis_audit.json').write_bytes(wire(report)+b'\n')
    print(json.dumps({k:report[k] for k in ('status','pid','year_acceptance','artificial_passes','generic_findings','control_bytes')},ensure_ascii=False),flush=True)


if __name__=='__main__':main()
