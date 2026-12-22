"""One-open independent QA of D70 prepared input tapes and frozen D66 provider."""
import argparse
from collections import Counter
from copy import deepcopy
import csv
from datetime import timedelta
import gzip
from hashlib import sha256
from importlib.util import module_from_spec,spec_from_file_location
import io
from pathlib import Path
import json
import os
import resource
import shutil
import sys
import time
import traceback

for v in ('OPENBLAS_NUM_THREADS','VECLIB_MAXIMUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','POLARS_MAX_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[v]='2'
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

import expected as ref

pa.set_cpu_count(2)
pa.set_io_thread_count(2)
H=Path(__file__).resolve().parent
N=H.parent
BOARD=N.parents[1]
CTL=BOARD/'中控/新中控接手_2026-12-01'
D70=N/'D_首桶复用行情原子_v70'
D66=N/'D_四锚点109日资格名册恢复_v66'
D67=N/'D_剩余39共享输入适配_v67'
A73=N/'A_首完整桶年共享输入与薄接入_v73'
C86=N/'C_D67资格与月量消费修复_v86'
MIB=1024**2
CAP={'encoded':96*MIB,'control':64*MIB,'decodedArrow':256*MIB,'output':64*MIB,'rss':1024*MIB,'disk':8*1024*MIB}
PIN={'D70':'5e1d426568a2a484923092032f7ec021de4c2773c569897bcf586ffc4f389559',
     'D66':'6935a668b88c90ce0305384f4613582ead886bc33e3547ad3e9477895c31b489',
     'A73':'8305bca727f68bd519950a100f3601ee13b194d96ebf789beb1898094bbb1e29',
     'D67_readset':'4913caad101b4bc70a7aa23bfdee6a3101b91de1442c5cd0bfbd1a2ebe2673af',
     'C86':'7aebc86c096103cb3aaa4facf85daa190664562b194bdee5dacf1e00cc0f9e0d'}
LEDGER={}
OUT=dict(checks={},counters={},differences={},caps=CAP)
COUNT=Counter(control=10018)
ALLOWED={}
OWN_OPEN=None
LOCAL_PUBLIC={
 N/'D_资格节点边界与压缩预算修复_v65'/'delivery_manifest.json',
 N/'D_资格节点边界与压缩预算修复_v65'/'qualification.py',
 D67/'delivery_manifest.json',D67/'supply.py',
}


def sha(raw):return sha256(raw).hexdigest()


def ident(p):
    s=p.stat()
    return (s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns)


def check(name,yes,evidence=None,*,fatal=True):
    row=dict(pass_=bool(yes),evidence=evidence)
    OUT['checks'][name]=row
    if not yes and fatal:
        raise AssertionError((name,evidence))


def save(p,x):
    body=json.dumps(x,ensure_ascii=False,indent=2,default=str).encode()+b'\n'
    COUNT['output']+=len(body)
    if COUNT['output']>CAP['output']:
        raise ValueError('output budget')
    with p.open('xb') as f:f.write(body)


def audit(event,args):
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).resolve()
    if not p.is_relative_to(BOARD) or p.is_relative_to(H) or '.venv-qlib' in p.parts or '.venv' in p.parts:
        return
    if p==OWN_OPEN and not (args[2]&(os.O_WRONLY|os.O_CREAT|os.O_TRUNC|os.O_RDWR)):
        return
    if p in LOCAL_PUBLIC and not (args[2]&(os.O_WRONLY|os.O_CREAT|os.O_TRUNC|os.O_RDWR)):
        COUNT['control']+=p.stat().st_size
        if COUNT['control']>CAP['control']:
            raise RuntimeError('indirect controls cap')
        OUT.setdefault('indirect_public_control_reads',[]).append(str(p))
        return
    OUT.setdefault('denied_attempts',[]).append(str(p))
    raise RuntimeError('OUTSIDE_EXACT_READ_SET: '+str(p))


def read(p, expected, kind):
    global OWN_OPEN
    p=Path(p)
    s=ident(p)
    if str(p) in LEDGER or p.resolve()!=p:
        raise ValueError('repeated or relocated physical input')
    if kind!='control' and ALLOWED.get(str(p))!=expected:
        raise ValueError('not authorized exact payload')
    if 'bytes' in expected and s[2]!=expected['bytes'] or 'stat' in expected and list(s)!=expected['stat']:
        raise ValueError('stat mismatch before open')
    if COUNT[kind]+s[2]>CAP[kind]:
        raise ValueError('read budget')
    row=dict(path=str(p),kind=kind,opens=0,bytes=0,sha256=None)
    LEDGER[str(p)]=row
    OWN_OPEN=p
    try:
        with p.open('rb') as f:
            row['opens']=1
            b=f.read(s[2]+1)
    finally:
        OWN_OPEN=None
    row.update(bytes=len(b),sha256=sha(b))
    COUNT[kind]+=len(b)
    if len(b)!=s[2] or ident(p)!=s or row['sha256']!=expected['sha256']:
        raise ValueError('stat or content SHA mismatch after open')
    return b


def control(p,digest, size=None):
    return read(p,{'sha256':digest} if size is None else {'bytes':size,'sha256':digest},'control')


def loadpin(pin,type_='control'):
    return read(Path(pin['path']),pin,type_)


def decoded_ffi(pin, columns=None):
    raw=loadpin(pin,'encoded')
    t=pq.ParquetFile(pa.BufferReader(raw),pre_buffer=False).read(columns=columns,use_threads=False)
    COUNT['decodedArrow']+=t.nbytes
    LEDGER[pin['path']].update(decodes=1,decoded_arrow=t.nbytes,rows=len(t),columns=t.column_names)
    if COUNT['decodedArrow']>CAP['decodedArrow']:
        raise ValueError('decoded Arrow budget')
    return t


def arrays(table):
    out={}
    for field,col in zip(table.schema,table.columns,strict=True):
        c=col.combine_chunks()
        valid=c.is_valid().to_numpy(zero_copy_only=False)
        if pa.types.is_date32(c.type):
            c=c.cast(pa.int32())
        if pa.types.is_timestamp(c.type):
            c=c.cast(pa.int64())
        if c.null_count and (pa.types.is_integer(c.type) or pa.types.is_floating(c.type)):
            c=pc.fill_null(c,pa.scalar(0,type=c.type))
        out[field.name]=(c.to_numpy(zero_copy_only=False),valid)
    return out


def compare(name,reference,obtained):
    differences={}
    if list(reference)!=list(obtained):
        differences['schema_order']=dict(expected=list(reference),actual=list(obtained))
    for field,wanted in reference.items():
        if field not in obtained:
            continue
        lhs,lmask=wanted
        rhs,rmask=obtained[field]
        if len(lhs)!=len(rhs):
            differences[field]={'expected_length':len(lhs),'actual_length':len(rhs)}
            continue
        common=lmask&rmask
        if lhs.dtype.kind=='f' or rhs.dtype.kind=='f':
            lval=lhs.astype(np.float64,copy=False)[common].view(np.uint64)
            rval=rhs.astype(np.float64,copy=False)[common].view(np.uint64)
        else:
            lval=lhs[common]
            rval=rhs[common]
        neq=np.flatnonzero(lval!=rval)
        missing=np.flatnonzero(lmask!=rmask)
        if len(neq) or len(missing):
            dif={'non_null_value_or_bits_diff':len(neq),'nullability_diff':len(missing),
                'value_row_examples':np.flatnonzero(common)[neq[:8]].tolist(),'null_row_examples':missing[:8].tolist()}
            differences[field]=dif
    OUT['differences'][name]=differences
    check(name,not differences,{'columns':len(reference),'rows':len(next(iter(reference.values()))[0]),
                              'difference_fields':len(differences)},fatal=False)


def resolve():
    m=json.loads(control(D70/'delivery_manifest.json',PIN['D70'],3246))
    rset=json.loads(control(D67/'readset.json',PIN['D67_readset']))
    a=json.loads(control(A73/'INPUT_DATA_MANIFEST.json',PIN['A73']))
    d=json.loads(control(D66/'delivery_manifest.json',PIN['D66']))
    c=json.loads(control(C86/'delivery_manifest.json',PIN['C86']))
    pre=json.loads(loadpin(m['own_members']['preflight.json']))
    witness=json.loads(loadpin(m['own_members']['readback.json']))
    # This linked JSON was opened once for schema inspection before the main run.
    # Its existing frozen receipt remains the pin; do not reopen it to obtain a fresh hash.
    received=m['linked_outputs']['receipt.json']
    check('D70_receipt_preinspection_reuse',
          ident(Path(received['path']))[2]==10018 and witness['linked_outputs']['receipt.json']==received
          and witness['original_quote_body_or_footer']==0 and witness['old_beta_fiscal']==0)
    OUT['earlier_metadata_read_after_delegation']={
      'path':received['path'],'opens':1,'bytes':10018,'same_buffer_sha_captured':False,
      'existing_frozen_pin_evidence':received['sha256'],'reopened_in_main':False}
    outputs={k:v for k,v in m['linked_outputs'].items() if k!='receipt.json'}
    a_parts={f['path']:f for f in a['files'] if f['relative_path'].startswith('bucket08_input_v1/parts/source_rg')
             and f['relative_path'].endswith('.parquet')}
    inputs=rset['stage1_market']['bucket08_cache']
    actual_npz=d['linked_producer_outputs']['rosters.npz']
    check('exact_13_cache_shards_pins',len(a_parts)==len(inputs)==13 and set(a_parts)=={x['path'] for x in inputs}
      and all(all(a_parts[x['path']][k]==x[k] for k in ('bytes','sha256')) for x in inputs)
      and sum(x['bytes'] for x in inputs)==63320321 and pre['cache_stat_pins']==inputs)
    check('exact_D66_nominal_roster_pin',all(actual_npz[k]==rset['roster'][k] for k in ('path','bytes','sha256')))
    check('exact_three_output_bodies_bound',sum(r['bytes'] for r in outputs.values())==6727201
        and witness['linked_outputs']==m['linked_outputs'] and not m['numeric_factors_released'])
    geo_pin=pre['release']['geometry']
    check('D69_exact_geometry_pin',geo_pin['sha256']=='b5c90397b1d0239536e5a1c024640bfd5c24e557a13f145c127b13403ed507cc'
          and geo_pin['bytes']==343678)
    raw_inputs=[*inputs,*outputs.values(),rset['roster']]
    ALLOWED.update({x['path']:x for x in raw_inputs})
    check('actual_payload_preflight_under_cap',len(ALLOWED)==17 and sum(x['bytes'] for x in raw_inputs)==79956840
          and sum(x['bytes'] for x in raw_inputs)<=CAP['encoded'])
    for pin in raw_inputs:
        cur=ident(Path(pin['path']))
        if cur[2]!=pin['bytes'] or 'stat' in pin and list(cur)!=pin['stat']:
            raise ValueError('preflight path stat drift')
    contract=pre['release']
    check('producer_raw_and_other_feeds_not_authorized',contract['raw_body_bytes']==contract['raw_footer_bytes']==0
          and not contract['factor_calculation'])
    thin=loadpin(rset['pins']['nodes'])
    nodes=json.loads(thin)
    geo=json.loads(loadpin(geo_pin))
    ix=json.loads(loadpin(d['linked_producer_outputs']['index.json']))
    calendar=list(csv.DictReader(io.StringIO(gzip.decompress(loadpin(rset['XNAS_calendar'])).decode())))
    rr=c['files']['consumer.py']
    script=C86/'consumer.py'
    native=control(script,rr['sha256'],rr['bytes'])
    s=spec_from_file_location('_c87_adopted_c86',script)
    adapter=module_from_spec(s)
    sys.modules[s.name]=adapter
    exec(compile(native,str(script),'exec'),vars(adapter))
    return inputs,outputs,rset['roster'],ix,nodes,geo,calendar,adapter


def verify_rosters(pin,ix,plan,geo,calendar,c86):
    raw=loadpin(pin,'encoded')
    keys=('native','date','state','master_line','life_line','exchange_line','sic_line')
    with np.load(io.BytesIO(raw),allow_pickle=False) as f:
        axes={k:f[k] for k in keys}
    del raw
    LEDGER[pin['path']].update(decodes=1,decoded_array_bytes=sum(v.nbytes for v in axes.values()),arrays=list(axes))
    date_index={v:i for i,v in enumerate(axes['date'].tolist())}
    by_native={int(n):j for j,n in enumerate(axes['native'])}
    provider=c86.PreparedRosterProvider(axes,ix,plan['nodes'],calendar,origin='REAL',
        roster_locator=pin['path']+'@'+pin['sha256'],index_locator='D66#index.json@20be67966f104a9d6ffc3d6dfde11b78492253ca8901dcd260a6fc7899fd2b02')
    pools=provider.as_pools()
    counter=Counter()
    partitions={}
    checks=0
    for node in plan['nodes']:
        if not node['is_XNAS_roster']:
            continue
        key,day=node['key'],node['date_key']
        r=pools.get(key)
        j=date_index[day]
        st=axes['state'][j]
        eligible,excluded,unknown=(set(axes['native'][st==x].tolist()) for x in (1,0,2))
        check('D66_node:'+key,len(r.axis)==21052 and list(r.axis)==axes['native'].tolist()
            and (r.eligible,r.excluded,r.unknown)==(eligible,excluded,unknown)
            and r.model_at==node['known_at_model'] and r.asof_at==node['asof_at']
            and r.origin=='REAL' and r.actual_published_at is r.actual_available_at is None
            and f'#state[{j},:]' in r.source_locator and r.source_locator.endswith('#'+key))
        partitions[key]=r.eligible
        counter.update(node_roles=1,compared_native_slots=len(r.axis),unknown_slots=len(unknown))
        for members in (eligible,excluded,unknown):
            if not members:
                continue
            n=min(members)
            loc=provider.candidate_locator(key,n)
            i=by_native[n]
            expected={k:int(axes[k][i] if k=='master_line' else axes[k][j,i]) for k in keys[3:]}
            assert loc['source_lines']=={k:v for k,v in expected.items() if v>0}
            assert loc['array_date_index']==j and loc['array_native_index']==i
            checks+=1
    check('D66_109_date_113_XNAS_node_boundary',len(date_index)==109 and counter['node_roles']==113)
    counter['verified_candidate_locator_examples']=checks
    # In-memory negative control drops a fully prepared date, retaining actual UNKNOWN on adjacent dates.
    prepared=[n for n in plan['nodes'] if n['is_XNAS_roster'] and n['key'].startswith('DAY:')]
    a,b=prepared[:2]
    embargo=date_index[a['date_key']]
    keep=np.arange(len(date_index))!=embargo
    smaller={k:(v if k in ('native','master_line') else v[keep]) for k,v in axes.items()}
    partial=dict(ix,dates=[x for x in ix['dates'] if x['date']!=a['date_key']])
    scratch=c86.PreparedRosterProvider(smaller,partial,plan['nodes'],calendar,origin='REAL',
        roster_locator=pin['path']+'#C87_IN_MEMORY_WITHHELD_DATE_PROBE',index_locator='D66#C87_IN_MEMORY_WITHHELD_DATE')
    try:
        scratch.for_node(a)
    except c86.RosterUnavailable as e:
        check('D66_real_provider_in_memory_absence_distinct_from_observed_UNKNOWN',
              e.reason=='HELD_ROSTER_DATE_NOT_PREPARED' and e.state=='HELD'
              and scratch.for_node(b).unknown==pools.get(b['key']).unknown)
    else:
        raise AssertionError('missing in-memory date produced a roster')
    bucket={int(n) for n in axes['native'] if n%64==8}
    price_members={a:set() for a in plan['anchors']}
    month_refs={}
    for edge in plan['edges']:
        a=edge['anchor']
        if edge['use']=='DAILY_RANK_OR_SCALE':
            price_members[a].update(partitions[edge['node']]&bucket)
        if edge['use']=='SELECTED_DELAYED_OUTPUT_ROSTER':
            monthly=partitions[edge['node']]&bucket
            if a in month_refs:
                assert month_refs[a]==monthly
            month_refs[a]=monthly
    bounds=[]
    for a,g in plan['anchors'].items():
        targets=set(g['selected_native_ids'])
        assert targets<=partitions['DELAYED:'+a]
        price_members[a].update(month_refs[a]|(targets&bucket))
        start=min(x['earliest_price_session'] for x in plan['necessary_price_intervals']
                  if x['anchor']==a and x.get('earliest_price_session'))
        bounds.append((start,g['endpoint'],price_members[a]))
    geometry=geo['buckets']['8']
    check('D69_bucket08_input_selection_rebuilt_from_full_node_rosters',set(geometry['candidate_ids'])==bucket
          and {k:set(v) for k,v in geometry['monthly_reference_by_anchor'].items()}==month_refs
          and set(geometry['monthly_reference_union'])==set().union(*month_refs.values())
          and {(a,b,frozenset(z)) for a,b,z in geometry['daily_bounds']}=={(a,b,frozenset(z)) for a,b,z in bounds})
    OUT['counters']['D66']=dict(counter,distinct_dates=len(date_index),independent_provider_not_source_rule_reimplementation=True)
    return bucket,bounds,month_refs


def collect(inputs,bucket):
    acc={k:([],[]) for k in ref.COLUMNS}
    total=0
    for i,pin in enumerate(inputs,1):
        t=decoded_ffi(pin,ref.COLUMNS)
        total+=len(t)
        check(f'A73_actual_NULL_and_required_axes_{i}',len(t)>0 and
             t['published_at'].null_count==t['available_at'].null_count==len(t)
             and all(t[name].null_count==0 for name in ('native_security_id','date','source_row_id','carrier_physical_ordinal')),
             {'rows':len(t),'arrow':t.nbytes})
        for field,(v,m) in arrays(t).items():
            acc[field][0].append(v)
            acc[field][1].append(m)
    raw={k:(np.concatenate(a),np.concatenate(b)) for k,(a,b) in acc.items()}
    day=raw['date'][0]
    natives=raw['native_security_id'][0]
    eligible=np.isin(natives,list(bucket))&(day>=ref.LEFT)&(day<=ref.int_day('2025-12-31'))
    check('A73_cache_source_790079_rows_and_unique_physical_ordinals',
          total==790079 and len(np.unique(raw['carrier_physical_ordinal'][0]))==total
          and len(np.unique(raw['source_row_id'][0]))==total)
    OUT['counters']['A73']=dict(cache_rows=total,geometry_in_scope=int(eligible.sum()),
        native_observed=len(np.unique(natives[eligible])),excluded_not_projected=int((~eligible).sum()))
    return {k:(a[eligible],b[eligible]) for k,(a,b) in raw.items()}


def quote_expected(raw,bounds):
    d,n=raw['date'][0],raw['native_security_id'][0]
    flag=np.zeros(len(d),bool)
    for first,last,group in bounds:
        flag|=(d>=ref.int_day(first))&(d<=ref.int_day(last))&np.isin(n,list(group))
    renames={'permaticker':'native_security_id','typed_bucket_physical_ordinal':'carrier_physical_ordinal'}
    return {k:tuple(a[flag] for a in raw[renames.get(k,k)]) for k in ref.DAILY_NAMES}


def volume_plan(quotes,refs,plan,sessions):
    """Choose deterministic real fixture cases by calendar/quality strata before output opens."""
    n,day=quotes['permaticker'][0],quotes['date'][0]
    stamps,known=quotes['assumed_available_at']
    volume,valid=quotes['volume']
    mask,masked=quotes['field_issue_mask']
    mo=day.astype('datetime64[D]').astype('datetime64[M]').astype(str)
    group={}
    for i,(x,m) in enumerate(zip(n,mo,strict=True)):
        group.setdefault((int(x),str(m)),[]).append(i)
    calendar={}
    for x in sessions:
        d=x['session_date']
        calendar.setdefault(d[:7],[]).append(ref.int_day(d))
    slots={}
    for anchor,members in sorted(refs.items()):
        anchor_no=int(anchor[:4])*12+int(anchor[4:])-1
        cutoff=ref.ns(plan['anchors'][anchor]['score_at'])
        for shift in range(5,-1,-1):
            mon=anchor_no-shift
            month=f'{mon//12:04}-{mon%12+1:02}'
            expected=calendar[month]
            for native in sorted(members):
                selected=sorted(group.get((native,month),[]),key=lambda i: day[i])
                complete=day[selected].tolist()==expected
                quality=valid[selected]&np.isfinite(volume[selected])&(volume[selected]>=0)&masked[selected]&((mask[selected]&784)==0)
                model=known[selected]&(stamps[selected]<=cutoff)
                def add(tag):
                    slots.setdefault(tag,dict(anchor=anchor,native=native,month=month,source_indices=selected,
                                              expected_dates=expected,full_coverage=complete,cutoff_ns=cutoff))
                if complete and model.all() and quality.all() and (volume[selected]==0).any():
                    add('COMPLETE_ZERO_INCLUDED')
                if complete and model.all() and not quality.all() and ((mask[selected]&784)!=0).any():
                    add('COMPLETE_784_MASK')
                if selected and not complete:
                    add('INCOMPLETE_PRICE_PREPARED_DATES')
                if not selected:
                    add('NO_OBSERVATION_UNPROVED_COVERAGE')
                if complete and not model.all():
                    add('COMPLETE_LATE_OR_MISSING_MODEL_CLOCK')
    check('bounded_predesignated_volume_strata',
          {'COMPLETE_ZERO_INCLUDED','INCOMPLETE_PRICE_PREPARED_DATES'}<=slots.keys(),list(slots))
    return slots


def actual_volume(c86,choices,quotes,out,plan):
    from datetime import timedelta
    from math import fsum
    names=('date','source_row_id','volume','field_issue_mask','assumed_available_at','available_at','published_at')
    wt=out.select(names)
    read={}
    for name,case in choices.items():
        indices=case['source_indices']
        seen=wt.take(pa.array(indices,type=pa.int64())).to_pylist()
        before=deepcopy(seen)
        expected=[ref.EPOCH+timedelta(days=d) for d in case['expected_dates']]
        cutoff=plan['anchors'][case['anchor']]['score_at']
        result=c86.strict_volume(seen,expected,full_coverage=case['full_coverage'],cutoff=cutoff)
        if not case['full_coverage'] or any(not quotes['assumed_available_at'][1][i]
                or quotes['assumed_available_at'][0][i]>case['cutoff_ns'] for i in indices):
            state,value='HELD',None
        elif any((not quotes['volume'][1][i] or not np.isfinite(quotes['volume'][0][i])
               or quotes['volume'][0][i]<0 or not quotes['field_issue_mask'][1][i]
               or quotes['field_issue_mask'][0][i]&784) for i in indices):
            state,value='SOURCE_NULL',None
        else:
            state,value='VALID',fsum(float(quotes['volume'][0][i]) for i in indices)
        check('C86_actual_model_volume:'+name,result['state']==state and result['value']==value and
              result['locators']==quotes['source_row_id'][0][indices].tolist() and
              all(r['available_at'] is r['published_at'] is None for r in seen) and seen==before,
              {'state':state,'observations':len(seen),'expected_sessions':len(expected)})
        read[name]=dict(state=state,observations=len(seen),expected_sessions=len(expected),
                        model_at=result['model_at'])
        if name=='COMPLETE_ZERO_INCLUDED':
            future=result['model_at']-timedelta(seconds=1)
            held=c86.strict_volume(seen,expected,full_coverage=True,cutoff=future)
            check('C86_actual_candidate_clock_early_counterfactual_is_HELD',held['state']=='HELD' and held['value'] is None)
    OUT['counters']['C86_volume']=read


def main(run):
    check('8GiB_local_disk',shutil.disk_usage(H).free>=CAP['disk'])
    ins,outputs,rpin,ix,plan,geo,cal,c86=resolve()
    bucket,bounds,refs=verify_rosters(rpin,ix,plan,geo,cal,c86)
    print('C87 provider and market geometry verified',flush=True)
    raw=collect(ins,bucket)
    expected=quote_expected(raw,bounds)
    candidates=volume_plan(expected,refs,plan,cal)
    score=max(ref.ns(a['score_at']) for a in plan['anchors'].values())
    source_info=ref.market_positions(raw,cal,score)
    month=ref.months(raw,source_info[0],set().union(*refs.values()),*source_info[2:])
    beta,seam=ref.beta(raw,source_info[0],source_info[1],*source_info[3:],score)
    del raw,source_info
    save(H/f'{run}_expected_before_output.json',dict(status='INDEPENDENT_INPUT_EXPECTATIONS_READY_BEFORE_D70_BODIES',
        daily_rows=len(expected['date'][0]),monthly_rows=len(month['month'][0]),beta_rows=len(beta['date'][0]),
        volume_strata={k:{n:v for n,v in x.items() if n!='source_indices' and n!='expected_dates'}
                        for k,x in candidates.items()},encoded_so_far=COUNT['encoded']))
    check('exact_expected_observation_domains',
          len(expected['date'][0])==45261 and len(np.unique(expected['permaticker'][0]))==91
          and len(month['month'][0])==14286 and len(np.unique(month['permaticker'][0]))==91
          and len(beta['date'][0])==144641 and len(np.unique(beta['permaticker'][0]))==177)
    print('C87 expected rows frozen; opening three output tapes once',flush=True)
    daily_output=decoded_ffi(outputs['daily_quote_atoms.parquet'])
    compare('daily_complete_exact_values_bits_masks_clocks_and_locators',expected,arrays(daily_output))
    actual_volume(c86,candidates,expected,daily_output,plan)
    del daily_output
    monthly_table=decoded_ffi(outputs['monthly_observed_atoms.parquet'])
    compare('monthly_complete_observations_endpoints_nominal_and_index_returns',month,arrays(monthly_table))
    mlabels=month['month'][0]
    OUT['counters']['monthly']=dict(rows=len(mlabels),calendar_final_rows=int(month['last_price_is_calendar_final_session'][0].sum()),
      finite_returns=int(month['monthly_price_index_return_last_observed'][1].sum()),
      adjacent_seam_Jan2021_finite=int(((mlabels=='2021-01')&month['monthly_price_index_return_last_observed'][1]).sum()))
    del monthly_table
    betatable=decoded_ffi(outputs['beta_post2020_daily_atoms.parquet'])
    compare('Beta_candidate_only_values_quality_clocks_prev_locators',beta,arrays(betatable))
    OUT['counters']['Beta_candidate_only']=dict(rows=len(betatable),cross_2020_predecessor_rows=seam,
      valid_returns=int(beta['price_index_return'][1].sum()),full_native_market_verified=False)
    check('all_17_payloads_single_buffer_SHA_decode_and_exactly_once',
          len([r for r in LEDGER.values() if r['kind']=='encoded'])==17 and
          all(r['opens']==r.get('decodes')==1 for r in LEDGER.values() if r['kind']=='encoded')
          and COUNT['encoded']==79956840)


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


if __name__=='__main__':
    t=time.monotonic()
    args=argparse.ArgumentParser()
    args.add_argument('--run-id',required=True)
    a=args.parse_args()
    if not a.run_id.isalnum():
        raise ValueError('choose a unique alphanumeric run id')
    result_path=H/f'{a.run_id}_result.json'
    if result_path.exists():
        raise ValueError('run receipt already exists')
    print(f'C87 start PID {os.getpid()}',flush=True)
    sys.addaudithook(audit)
    rc=1
    try:
        main(a.run_id)
        rc=0 if all(c['pass_'] for c in OUT['checks'].values()) else 2
    except BaseException as e:
        OUT['error']=repr(e)
        traceback.print_exc()
    finally:
        if rss()>CAP['rss']:
            rc=2
        OUT.update(pid=os.getpid(),exit=rc,seconds=time.monotonic()-t,peak_rss_bytes=rss(),counts=dict(COUNT),
        ledger=sorted(LEDGER.values(),key=lambda r:r['path']),threads=2,original_source_opens=0,other_buckets_read=0,
        old_beta_or_fiscal_read=0,formula_calls=0,labels=0,effects=0)
        save(result_path,OUT)
        print(f'C87 end PID {os.getpid()} exit {rc} checks {len(OUT["checks"])} encoded {COUNT["encoded"]} Arrow {COUNT["decodedArrow"]} RSS {rss()}',flush=True)
    sys.exit(rc)
