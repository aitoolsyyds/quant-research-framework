"""One A73 cache read and independent C76 expectations for frozen B71 samples."""
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from decimal import Decimal as D, localcontext
from fractions import Fraction as F
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from types import ModuleType
import ast
import csv
import gzip
import io
import json
import math
import os
import re
import shutil
import struct
import sys
import traceback
import zipfile

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from freeze_scope import (H,N,LIVE,B65,A73_RUN,YEARS,MIB,Reader,require,wire,pin,rss,save,
                          members,load_A73,scope_keys)

FROZEN='fbba1ef257c3bd7668fff9a910b41a1aefb8d44ee7a6664429ba7d4783f4648e'
C76=N/'C_A68月度61真实校准预期_v76'
A65=N/'A_B53首批61独立验收_v65'
B41=N/'B_MONTH56输出说明修正_v41'
C37=N/'C_参考日期RF五项共享上下文_v37'
B47=N/'B_月度47项独立审查_v1'
BHL=N/'B_市场量价四项独立审查_v1'
PINS={C76:'a1e5c2ca5f9cb2a25bba12e69b0a5bf58c7a24868f7251d32c9ce6dbec3c1861'}
PRICE=('high','low','close','closeadj','closeunadj','volume','open')
MASKS=dict(zip(PRICE,(898,900,776,800,832,784,897),strict=True))
KEEP=('native_security_id','date','source_namespace_id','source_row_id','original_row_group','original_row_offset',
      'carrier_row_group','carrier_row_offset','carrier_physical_ordinal','assumed_available_at','published_at',
      'available_at','field_issue_mask',*PRICE[:-1])
EPOCH=date(1970,1,1)

def pure_defs(raw,names,bindings):
    defs=[x for x in ast.parse(raw).body if isinstance(x,ast.FunctionDef) and x.name in names]
    require({x.name for x in defs}==set(names),'EXACT_PURE_FUNCTION_BINDINGS')
    env=dict(bindings)
    exec(compile(ast.Module(body=defs,type_ignores=[]),'<pinned B65 pure functions>','exec'),env)
    return env


def scope(reader):
    freeze=reader.json(H/'SAMPLE_FROZEN.json',dict(bytes=1475,sha256=FROZEN))
    require(freeze['status']=='METADATA_ONLY_SAMPLE_FROZEN_BEFORE_QUOTE_VALUES' and freeze['price_body_opens']==0,'SEALED_PREQUOTE_SELECTION')
    refs={Path(x['path']).name:x for x in freeze['files']}
    selection=reader.json(H/'prespecified_scope.json',refs['prespecified_scope.json'])
    require(selection['bucket']==8 and selection['actual_vendor_publication'] is None and set(selection['years'])==set(YEARS),
            'B71_EXACT_BUCKET_AND_YEARS')
    per_native=defaultdict(list)
    wanted=set()
    for y,d in selection['years'].items():
        actual=[]
        for period,p in d['picks'].items():
            picks=[v['native'] for v in (p['control'],p['stress']) if v is not None]
            require(period.startswith(y) and len(set(picks))==len(picks) and
                    all(n in d['membership'][period] for n in picks),'FIXED_QUALIFIED_SAMPLE_IDS')
            for n in picks:
                per_native[n].append(dict(period_id=period,observation_endpoint=p['observation_endpoint'],score_at=p['score_at']))
            actual.extend(scope_keys({period:picks},selection['sources']))
        require(actual==d['sample'] and sha256(wire(actual)).hexdigest()==d['sample_key_sha256'] and len(actual)==1464,
                'FIXED_1464_EACH_YEAR')
        wanted.update(map(tuple,actual))
    require(len(wanted)==2928,'FIXED_2928_UNIQUE_KEYS')
    return selection,per_native,wanted


def resource_ok(arrow=0):
    require(arrow<=256*MIB and rss()<=1024*MIB and shutil.disk_usage(H).free>=8*1024*MIB,'ARROW_RSS_OR_DISK_RESERVE')


def read_a73(reader,stats):
    selection,per_native,_=scope(reader)
    caps={n:max(date.fromisoformat(t['observation_endpoint']) for t in samples) for n,samples in per_native.items()}
    b65=members(B65,reader)
    validator=pure_defs(reader.get(B65/'input_qa.py',b65['input_qa.py']),
                        {'parse_clocks','col','integer','validate_domain','logical_hash'},globals())
    get_int=validator['integer']
    refs,complete=load_A73(reader)
    refs={path:{k:r[k] for k in ('path','bytes','sha256')} for path,r in refs.items()}
    idx=reader.json(LIVE/'native_index.json',refs[str(LIVE/'native_index.json')])
    physical=reader.json(LIVE/'physical_readset.json',refs[str(LIVE/'physical_readset.json')])
    contract=reader.json(LIVE/'input_contract.json',refs[str(LIVE/'input_contract.json')])
    require(idx['run_id']==A73_RUN and contract['actual_published_at'] is contract['actual_available_at'] is None and
            len(caps)<=48 and len(complete['source_groups'])==len(physical['groups'])==13,'FROZEN_13_GROUPS_AND_ROLE_MODEL')
    path=H/'verified_input_v1'
    path.mkdir()
    refs_out={}
    clocks=None
    for name,binding in sorted(complete['public_references'].items()):
        public=Path(binding['path'])
        require(public.parent==LIVE/'public_references' and public.name==name and binding==refs[str(public)],
                'EXACT_PUBLIC_REFERENCE_MEMBER')
        raw=reader.get(public,binding,'payload')
        local=path/name
        with local.open('xb') as f:
            f.write(raw)
        refs_out[name]=pin(local,raw)
        if name.endswith('.gz'):
            clocks=validator['parse_clocks'](raw)
    require(clocks is not None and len(refs_out)==3 and sum(v['bytes'] for v in refs_out.values())==301548,
            'BOUNDED_REFERENCE_READS')
    for r in selection['years'].values():
        for p,anchor in r['monthly_axis'].items():
            require(anchor['actual_qualification_published_at'] is None and
                    clocks[anchor['observation_endpoint']]+timedelta(seconds=1)==datetime.fromisoformat(anchor['score_at']) and
                    anchor['qualification_model_at']==anchor['score_at'],f'PROSPECTIVE_ANCHOR_MODEL:{p}')
    trial=path/'sample_prefix.pending'
    out=None
    seen=set()
    physical_seen=set()
    carrier_seen=set()
    per_group=[]
    counters=Counter()
    try:
        for i,entry in enumerate(complete['source_groups']):
            f=Path(entry['facts']['path']);c=Path(entry['commit']['path'])
            require(f==LIVE/'parts'/f'source_rg{i:02d}.parquet' and entry['facts']==refs[str(f)] and
                    entry['commit']==refs[str(c)],'EXACT_PART_OR_COMMIT_REF')
            commit=reader.json(c,refs[str(c)])
            group=physical['groups'][i]
            require(commit['run_id']==A73_RUN and commit['source_group']==group['group']==i and
                    commit['rows']==entry['rows'] and commit['facts']==entry['facts'] and commit['one_row_group_per_native'] and
                    commit['typed_roundtrip'] and commit['source_rg_decode_calls']==1 and
                    group['bytes']==commit['compressed_source_read_bytes'],'FROZEN_GROUP_RECEIPT')
            raw=reader.get(f,refs[str(f)],'payload')
            pqf=pq.ParquetFile(pa.BufferReader(raw))
            require(pqf.metadata.num_rows==entry['rows'] and pqf.num_row_groups==len(commit['records']) and
                    set(KEEP)<=set(pqf.schema_arrow.names),'SOURCE_CACHE_FOOTER_SHAPE')
            groups=selected_rows=0
            for j,ns in enumerate(sorted(commit['records'],key=int)):
                n=int(ns)
                rec=commit['records'][ns]
                require(rec['cache_row_group']==j,'EXACT_NATIVE_CACHE_RG')
                if n not in caps or rec['day_start']>caps[n].isoformat():
                    continue
                external=dict(rec,source_group=i,path=str(f),part_sha256=entry['facts']['sha256'])
                require(external in idx['observations'][ns]['windows'],'NATIVE_SLICE_INDEX_BINDING')
                table=pqf.read_row_group(j,use_threads=False)
                stats['arrow_bytes']+=table.nbytes
                stats['rows_decoded']+=len(table)
                groups+=1
                resource_ok(stats['arrow_bytes'])
                require(len(table)==rec['rows'] and validator['logical_hash'](table)==rec['hash'],'NATIVE_RG_TYPED_DIGEST')
                ords=get_int(table,'carrier_physical_ordinal')
                offsets=get_int(table,'carrier_row_offset')
                orig=get_int(table,'source_row_id')
                od=get_int(table,'original_row_group')
                dates=get_int(table,'date',pa.int32())
                require(np.all(get_int(table,'native_security_id')==n) and n%64==8 and
                        np.all(get_int(table,'source_namespace_id')==1) and np.all(get_int(table,'carrier_row_group')==i) and
                        np.all((offsets>=0)&(offsets<group['rows'])) and np.array_equal(ords,offsets+group['row_start']) and
                        np.all((orig>=0)&(orig<45635360)) and np.all((od>=0)&(od<372)) and
                        np.all(get_int(table,'original_row_offset')>=0) and np.all(dates[1:]>dates[:-1]),
                        'SAMPLE_NATIVE_DATE_AND_SOURCE_COORDINATES')
                d=table['date'].to_pylist()
                require((d[0].isoformat(),d[-1].isoformat())==(rec['day_start'],rec['day_end']),'ACTUAL_RG_DATE_BOUNDARIES')
                count=int(np.searchsorted(dates,(caps[n]-EPOCH).days,side='right'))
                t=table.slice(0,count)
                require(count>0 and t['available_at'].null_count==t['published_at'].null_count==count and
                        t['ordinary_observation_ready'].null_count==count and
                        t['assumed_available_at'].to_pylist()==[clocks[dt.isoformat()] for dt in d[:count]],
                        'EACH_SELECTED_ROW_HAS_MODEL_CLOCK_AND_ACTUAL_NULL')
                validator['validate_domain'](t,counters)
                pairs={(n,dt.isoformat()) for dt in d[:count]}
                cset=set(map(int,ords[:count]));oset=set(map(int,orig[:count]))
                require(len(pairs)==len(cset)==len(oset)==count and not (pairs&seen or cset&carrier_seen or oset&physical_seen),
                        'CROSS_PART_UNIQUE_NATIVE_DATES_AND_COORDS')
                seen.update(pairs);carrier_seen.update(cset);physical_seen.update(oset)
                selected=t.select(KEEP)
                if out is None:
                    out=pq.ParquetWriter(trial,selected.schema,compression='zstd')
                require(sum(q.stat().st_size for q in H.rglob('*') if q.is_file())+selected.nbytes+MIB<64*MIB,
                        'NARROW_SAMPLE_PREWRITE_CAP')
                out.write_table(selected)
                selected_rows+=count
            per_group.append(dict(group=i,whole_archive_rows=entry['rows'],decoded_native_groups=groups,selected_rows=selected_rows,
                                 compressed_bytes=len(raw),sha256=entry['facts']['sha256']))
            print(f'B71 input group {i:02d}: sampled prefix rows {selected_rows}, Arrow cumulative {stats["arrow_bytes"]}',flush=True)
            del pqf,raw
    finally:
        if out is not None:
            out.close()
    require(sum(g['whole_archive_rows'] for g in per_group)==790079 and reader.bytes['payload']==63320321+301548 and seen,
            'EVERY_ALLOWED_SOURCE_BUFFER_ONCE')
    sample=path/'sample_prefix.parquet'
    trial.rename(sample)
    actual_end=[]
    for r in selection['years'].values():
        for period,record in r['picks'].items():
            for role in ('control','stress'):
                pick=record[role]
                if pick is not None:
                    n=pick['native'];d=record['observation_endpoint'];present=(n,d) in seen
                    metadata=pick['endpoint_evidence']
                    require((metadata!='CONFIRMED_WINDOW_BOUNDARY' or present) and
                            (metadata!='OUTSIDE_ALL_OBSERVED_WINDOWS' or not present),'SAMPLE_ENDPOINT_BOUNDS_VALIDATED')
                    actual_end.append(dict(period=period,native=n,role=role,endpoint=d,observed=present))
    return dict(status='PASS_INPUT_ONLY',prepared_sample_rows=len(seen),sample=pin(sample,sample.read_bytes()),
                selected_native_count=len(caps),natives_without_observations=sorted(set(caps)-{n for n,d in seen}),
                per_group=per_group,public_reference_checkpoints=refs_out,endpoint_observations=actual_end,
                field_quality=dict(counters),input_archive=A73_RUN,read_events=list(reader.reads.values()))


def oracle_definitions(reader):
    m=members(B65,reader)
    env=pure_defs(reader.get(B65/'oracle_expected.py',m['oracle_expected.py']),
                  {'read_planned_c76','pure_scope'},globals())
    return env['pure_scope'](reader)


def input_receipt(reader,expected_sha):
    p=H/'verified_input_v1/input_receipt.json'
    d=reader.json(p,expected_sha)
    require(d['status']=='PASS_INPUT_ONLY' and d['A73_source_opens']==0 and d['formula_calls']==0 and
            d['input_archive']==A73_RUN and d['bytes']['payload']==63621869,'EXACT_INPUT_RECEIPT')
    return d


def load_checkpoint(reader,meta,columns=None):
    p=Path(meta['sample']['path'])
    require(p==H/'verified_input_v1/sample_prefix.parquet','ONLY_B71_NARROW_OWN_CHECKPOINT')
    table=pq.ParquetFile(pa.BufferReader(reader.get(p,meta['sample'],'own_checkpoint'))).read(columns=columns,use_threads=False)
    require(len(table)==meta['prepared_sample_rows'],'SAMPLED_CHECKPOINT_ROW_COUNT')
    resource_ok(table.nbytes)
    return table


def compute(reader,meta,stats):
    selection,per_native,wanted=scope(reader)
    oracle,parsers,contracts,oracles,module=oracle_definitions(reader)
    require(set(contracts)==set(selection['sources']),'EXACT_61_MATH_CONTRACTS')
    public={name:reader.get(ref['path'],ref,'own_checkpoint') for name,ref in meta['public_reference_checkpoints'].items()}
    require(len(public)==3 and sum(map(len,public.values()))==301548,'OWN_3_PUBLIC_CHECKPOINTS')
    cal,dates=parsers['parse_calendar'](next(b for n,b in public.items() if n.endswith('.gz')),'1997-12-31','2025-12-31')
    archives=(parsers['parse_ff'](next(b for n,b in public.items() if '_daily_' in n),'daily'),
              parsers['parse_ff'](next(b for n,b in public.items() if n.endswith('.zip') and '_daily_' not in n),'monthly'))
    table=load_checkpoint(reader,meta)
    stats['arrow_bytes']=table.nbytes
    rows={n:{} for n in per_native}
    for batch in table.to_batches(max_chunksize=4096):
        for row in batch.to_pylist():
            n=row['native_security_id'];day=row['date'].isoformat()
            require(day not in rows[n] and row['assumed_available_at']==cal[1][day] and row['source_namespace_id']==1 and
                    row['published_at'] is row['available_at'] is None,'OWN_TYPED_SAMPLE_COORDINATES_AND_CLOCKS')
            rows[n][day]=dict(namespace=row['source_namespace_id'],carrier=row['carrier_physical_ordinal'],
                             clock=row['assumed_available_at'],mask=row['field_issue_mask'],**{f:row[f] for f in PRICE[:-1]})
    del table
    out=H/'expected_v1'
    out.mkdir()
    ep=out/'expected_rows.jsonl.gz';dp=out/'dependency_nodes.jsonl.gz'
    start_bytes=sum(p.stat().st_size for p in H.rglob('*') if p.is_file())
    used=set();byyear=defaultdict(Counter);reasons=Counter();hex_scalars=0
    first_bad={};month_plans={}
    with ep.open('xb') as ef, dp.open('xb') as df:
        with gzip.GzipFile(fileobj=module['Limited'](ef,lambda:start_bytes+df.tell(),63*MIB),mode='wb',mtime=0) as ez, \
             gzip.GzipFile(fileobj=module['Limited'](df,lambda:start_bytes+ef.tell(),63*MIB),mode='wb',mtime=0) as dz:
            trace=module['Trace'](dz)
            scope_type=module['adapt_scope'](oracle,trace,first_bad,month_plans)
            for n,target in sorted(per_native.items()):
                seq=rows.pop(n)
                months={oracle.month(t['observation_endpoint']) for t in target}
                hl_fields=('high','low','close','volume')
                valid=[]
                for d,r in sorted(seq.items()):
                    if not all(r[f] is not None and not r['mask']&MASKS[f] and math.isfinite(r[f]) and
                               (r[f]>=0 if f=='volume' else r[f]>0) for f in hl_fields):
                        first_bad[n]=d
                        break
                    valid.append(dict(session_date=d,**{f:r[f] for f in hl_fields}))
                month_plans[n]=defaultdict(list)
                for r in oracles['independent_hl'](valid):
                    m=oracle.month(r['date'])
                    if m in months:
                        month_plans[n][m].append(r)
                for t in sorted(target,key=lambda x:x['period_id']):
                    end=t['observation_endpoint']
                    require(cal[2][oracle.month(end)]==end and cal[1][end]+timedelta(seconds=1)==datetime.fromisoformat(t['score_at']),
                            'INDEPENDENT_CALENDAR_AND_DECISION_CLOCK')
                    bounded={d:r for d,r in seq.items() if d<=end}
                    v=scope_type(n,cal,dates,bounded,archives,t,oracles,contracts)
                    for source in sorted(contracts):
                        row=v.calculate(source)
                        k=tuple(row['key'])
                        require(k in wanted and k not in used,'EXACT_GATED_INDEPENDENT_EXPECTATION')
                        used.add(k);byyear[k[0][:4]][row['state']]+=1;reasons[str(row['reason'])]+=1
                        hex_scalars+=isinstance(row['raw_exact'],dict)
                        ez.write(wire(row)+b'\n')
                del month_plans[n]
                resource_ok(stats['arrow_bytes'])
                print(f'B71 expected native {n}: complete {len(used)} / {len(wanted)}',flush=True)
    require(used==wanted,'COMPLETE_2928_CASES')
    return dict(status='INDEPENDENT_EXPECTATIONS_COMPUTED',keys=len(used),states_by_year=byyear,reasons=reasons,
                oracle_locator_nodes=len(trace.seen),oracle_unique_node_leaf_occurrences=trace.leaves,
                exact_hex_scalars=hex_scalars,fixed_tolerance=dict(abs=1e-12,rel=1e-10),source_contracts=contracts,
                artifacts=[pin(p,p.read_bytes()) for p in (ep,dp)],
                formula_lane='Frozen C76 independent calculator and Dependency Trace; B65 public pure bootstrap',
                independent_scope='Selected 48 eligible security-months only')


def readback(reader,meta,expected_ref,stats):
    selection,_,wanted=scope(reader)
    m=members(B65,reader)
    validator=pure_defs(reader.get(B65/'verify_expected.py',m['verify_expected.py']),{'assert_scalar'},
                        dict(globals(),Fraction=F))
    get_scalar=validator['assert_scalar']
    p=H/'expected_v1/oracle_receipt.json'
    signed=reader.json(p,expected_ref)
    require(signed['status']=='INDEPENDENT_EXPECTATIONS_COMPUTED' and signed['keys']==len(wanted),'READBACK_EXPECTATION_SCOPE')
    table=load_checkpoint(reader,meta,['native_security_id','date','source_namespace_id','carrier_physical_ordinal','assumed_available_at'])
    stats['arrow_bytes']=table.nbytes
    coords={(r['source_namespace_id'],r['carrier_physical_ordinal']):(r['native_security_id'],r['date'].isoformat(),r['assumed_available_at'])
            for r in table.to_pylist()}
    require(len(coords)==len(table),'READBACK_PHYSICAL_COORDS_UNIQUE')
    del table
    er={Path(a['path']).name:a for a in signed['artifacts']}
    graph_path=H/'expected_v1/dependency_nodes.jsonl.gz'
    nodes={}
    for line in gzip.GzipFile(fileobj=BytesIO(reader.get(graph_path,er[graph_path.name],'own_checkpoint'))):
        h,atoms,literals=json.loads(line)
        ids=[];positions=[]
        for atom in atoms:
            x,field=divmod(atom,8)
            ns,o=divmod(x,1<<40)
            require((ns+1,o) in coords and 0<=field<6,'READBACK_ONLY_PINNED_SAMPLED_LEAF')
            ids.append(f'Q:{ns+1}:{o}:{PRICE[field]}')
            positions.append((ns+1,o))
        combined=sorted(ids+literals)
        require(len(combined)==len(set(combined)) and h==sha256(wire(combined)).hexdigest() and h not in nodes,
                'READBACK_FULL_NODE_CONTENT')
        nodes[h]=(len(combined),positions)
    require(len(nodes)==signed['oracle_locator_nodes'],'READBACK_NODE_COUNT')
    p=H/'expected_v1/expected_rows.jsonl.gz'
    seen=set();visited=set();exact=0;hexes=0;states=defaultdict(Counter)
    for line in gzip.GzipFile(fileobj=BytesIO(reader.get(p,er[p.name],'own_checkpoint'))):
        r=json.loads(line)
        k=tuple(r['key']);period,n,source,_=k
        require(k in wanted and k not in seen and r['origin']=='REAL','READBACK_UNIQUE_EXPECTED_ROW')
        seen.add(k);states[period[:4]][r['state']]+=1
        exact+=get_scalar(r);hexes+=isinstance(r['raw_exact'],dict)
        for name,expected in [('source_version','source_version'),('project_version','project_version'),
                              ('parameters','parameters'),('unit_basis','unit'),('input_fields','input_fields')]:
            require(r[name]==signed['source_contracts'][source][expected],'READBACK_BOUND_SOURCE_CONTRACT')
        anchor=selection['years'][period[:4]]['monthly_axis'][period]
        latest=r['latest_input_available_at']
        require(r['observation_endpoint']==anchor['observation_endpoint'] and
                r['signal_available_at']==r['qualification_model_at']==anchor['score_at'] and
                r['actual_available_at'] is r['actual_published_at'] is r['actual_qualification_published_at'] is None and
                (latest is None or datetime.fromisoformat(latest)<=datetime.fromisoformat(anchor['score_at'])),
                'READBACK_POINT_IN_TIME_CONTRACT')
        signal=datetime.fromisoformat(anchor['score_at'])
        for g in [r['direct_node'],*r['month_nodes'].values()]:
            h=g['sha256'];size,positions=nodes[h]
            require(size==g['count'] and all(coords[pos][0]==n and coords[pos][1]<=r['observation_endpoint'] and
                    coords[pos][2]<=signal for pos in positions),'READBACK_ALL_PHYSICAL_LEAF_OWNERS_ENDS_AND_CLOCKS')
            visited.add(h)
    require(seen==wanted and visited==set(nodes) and states==signed['states_by_year'] and hexes==signed['exact_hex_scalars'] and
            sum(n for n,_ in nodes.values())==signed['oracle_unique_node_leaf_occurrences'],'COMPLETE_READBACK_STATUS_COUNTS')
    return dict(status='PASS_2928_INDEPENDENT_EXPECTED_ROWS_AND_DEPENDENCIES',keys=len(seen),states_by_year=states,
                dependency_nodes=len(nodes),node_leaf_occurrences=sum(n for n,_ in nodes.values()),
                exact_rational_or_decimal_scalars=exact,exact_large_hex_scalars=hexes)


def main():
    mode=sys.argv[1];reader=Reader();stats=Counter();start=__import__('time').monotonic()
    require(mode in {'--control-only','--input','--expected','--readback'},'EXPLICIT_VALID_RUN_MODE')
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    print(f'B71 {mode} PID={os.getpid()}',flush=True)
    result={}
    if mode=='--control-only':
        selection,_,wanted=scope(reader)
        oracle,parsers,contracts,oracles,module=oracle_definitions(reader)
        require(set(contracts)==set(selection['sources']) and len(wanted)==2928,'PUBLIC_FORMULA_SCOPE_BINDING')
        # Reuse C76's real finish method with an artificial fraction much larger
        # than the decimal integer conversion cutoff; no price body is opened.
        encoder=module['adapt_scope'](oracle,module['Trace'](io.BytesIO()),{}, {})
        sid=next(s for s in module['REPRESENTATIVES'] if s in contracts)
        t=datetime.fromisoformat('2021-01-04T22:00:00+00:00')
        obj=object.__new__(encoder)
        obj.end='2020-12-31';obj.period='202012';obj.pid=8;obj.rows={};obj.signal=t;obj.contracts=contracts
        q=F((1<<17000)+3,(1<<16999)+1)
        r=obj.finish(sid,q,'FINITE','ARTIFICIAL_HEX',(),())
        h=r['raw_exact'];require(F(int(h['numerator_hex'],16),int(h['denominator_hex'],16))==q,'FROZEN_HEX_SCALAR_ROUNDTRIP')
        print(json.dumps(dict(status='CONTROL_PREFLIGHT_PASS',pid=os.getpid(),quote_payload_opens=0,
                              large_fraction_bit_length=q.numerator.bit_length(),read_bytes=dict(reader.bytes))),flush=True)
        return
    receipt={'--input':'verified_input_v1/input_receipt.json','--expected':'expected_v1/oracle_receipt.json',
             '--readback':'expected_v1/readback_receipt.json'}[mode]
    try:
        resource_ok()
        if mode=='--input':
            result=read_a73(reader,stats)
        else:
            meta=input_receipt(reader,sys.argv[2])
            result=compute(reader,meta,stats) if mode=='--expected' else readback(reader,meta,sys.argv[3],stats)
    except Exception:
        result.update(status='FAIL',error=traceback.format_exc())
        raise
    finally:
        dest=H/receipt
        dest.parent.mkdir(exist_ok=True)
        result.update(pid=os.getpid(),mode=mode,wall_seconds=__import__('time').monotonic()-start,peak_rss_bytes=rss(),
                      bytes=dict(reader.bytes),stats=dict(stats),reads=list(reader.reads.values()),
                      A73_source_opens=0,A80_numeric_result_opens=0,old_oracle_numeric_results_opened=0,labels_or_effects=0,
                      formula_calls=result.get('keys',0) if mode=='--expected' else 0)
        save(dest,result)
    print(json.dumps({k:result[k] for k in ('status','pid','keys','prepared_sample_rows','stats','bytes','peak_rss_bytes') if k in result}),flush=True)


if __name__=='__main__':
    main()
