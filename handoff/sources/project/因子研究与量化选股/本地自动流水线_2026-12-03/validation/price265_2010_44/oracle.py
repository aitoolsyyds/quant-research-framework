"""Compute the pinned independent sample from already approved D77 frame buffers."""
from collections import Counter, defaultdict
from contextlib import ExitStack
from datetime import datetime
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import sys
from types import ModuleType

import plan as p
import pyarrow as pa
import pyarrow.parquet as pq

PRESPEC_SHA='27abc443583ac12e8f3f9f8e862356f2a091e8a94592b37da9b03c3f621e4a4b'
B129=p.NUM/'B_技术265六日校准独立验收准备_v129/independent_core.py'
B129_SHA='8863235342e6e0c33e97c717521d05b1c45a4c43916dbb379d531e8e6efed618'
C89=p.NUM/'C_D77两桶缓存独验准备_v89/verify_frame.py'
C89_SHA='ac393263e279c92949b71e31982fa7e4b682555b652f00a57124c881a7fdd333'
C_MASK=p.HERE.parents[1]/'technical_adapter/price_production_adopted/bucket_2010_44_targets.json'
C_MASK_SHA='eeedc71e04db30e4f785e1d38230d75dbfdc474a1f9eea7e81d83f1dc1312d2e'
TOLERANCE={'abs':1e-12,'rel':1e-12}


def load_public(path, digest, name):
    data, ref=p.read(path)
    p.need(ref['sha256']==digest,'FROZEN_PUBLIC_NUMERIC_OR_FRAME_CODE')
    module=ModuleType(name)
    module.__file__=str(path)
    exec(compile(data,str(path),'exec'),vars(module))
    return module


def leaf(n,d,observed,clocks,cutoff,core):
    market=observed.get(d)
    target=clocks[d]
    if market is None:
        return [d,f'B54_REAL:ABSENT:{n}:{d}:close',target.isoformat(),'SOURCE_NULL']
    stamp=market['assumed_available_at']
    state,_=core.valid_close(d,observed,cutoff,target)
    addr='B54_REAL:P:'+':'.join(str(market[k]) for k in ('original_row_group','original_row_offset','source_row_id'))+':close'
    return [d,addr,stamp.isoformat() if stamp is not None else None,state]


def earliest_eligible_anchor(indexed, day, boundary):
    if boundary=='UNKNOWN':
        return None,'HELD','UNKNOWN_EARLIER_NATIVE_PREFIX'
    if indexed is None or indexed>day:
        return None,'SOURCE_NULL','NO_NATIVE_OBSERVATION_BY_ENDPOINT'
    return indexed,None,None


def derive(sid, n, day, indexed, dates, positions, observed, clocks, cutoff, core, *, boundary='PROVED'):
    if sid=='TALIB::SMA':
        start=positions[day]-29
        p.need(start>=0,'SMA30_FULL_LOGICAL_PREHISTORY')
        axis=dates[start:positions[day]+1]
        seed=None
        minimum=30
    else:
        seed,status,why=earliest_eligible_anchor(indexed,day,boundary)
        if status is not None:
            return dict(state=status,expected=None,expected_exact=None,reason_code=why,seed_date=None,
                        prefix_bars=None,latest_input_available_at=None,dependencies=[],stc_numeric_pending=False)
        axis=dates[positions[seed]:positions[day]+1]
        minimum={'TALIB::EMA':30,'TALIB::RSI':15,'TALIB::STC':68}[sid]
    dependencies=[leaf(n,d,observed,clocks,cutoff,core) for d in axis]
    states=Counter(x[3] for x in dependencies)
    latest=max((datetime.fromisoformat(x[2]) for x in dependencies if x[2] is not None
                and clocks[x[0]]<=datetime.fromisoformat(x[2])<=cutoff),default=None)
    value=None
    why=None
    pending=False
    if states['HELD']:
        status='HELD'
        why='REQUIRED_PREFIX_OR_WINDOW_CLOCK_UNAVAILABLE'
    elif states['SOURCE_NULL']:
        status='SOURCE_NULL'
        why='KNOWN_MISSING_REQUIRED_WINDOW' if seed is None else 'KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET'
    elif len(axis)<minimum:
        status='SOURCE_NULL'
        why='INSUFFICIENT_DECLARED_SEED_WARMUP'
    elif sid=='TALIB::STC':
        status='PENDING_CERTIFICATE_NUMERIC_INDEPENDENT'
        pending=True
    else:
        status,value=core.window_result(sid,axis,observed,clocks,cutoff)
        p.need(status=='FINITE' and value is not None,'INDEPENDENT_LITERAL_SHOULD_BE_FINITE')
    if isinstance(value,Fraction):
        exact={'numerator':str(value.numerator),'denominator':str(value.denominator)}
    elif isinstance(value,Decimal):
        exact={'decimal90':str(value)}
    else:
        exact=None
    return dict(state=status,expected=None if value is None else float(value),expected_exact=exact,
                reason_code=why,seed_date=seed,prefix_bars=len(axis) if seed is not None else None,
                latest_input_available_at=latest.isoformat() if latest else None,dependencies=dependencies,
                stc_numeric_pending=pending)


def read_selected(meta, plan, index, clocks, frame):
    refs=meta['parts']
    commit_refs={Path(ref['path']).stem.split('.')[0]:ref for ref in meta['input_controls']
                 if ref['path'].endswith('.commit.json') and 'source_rg' in Path(ref['path']).name}
    p.need(set(commit_refs)=={Path(ref['path']).stem for ref in refs},'EXACT_D77_COMMIT_READSET')
    chosen=defaultdict(list)
    ceilings={}
    for c in plan['coordinates']:
        n=c['native']; ceilings[n]=max(c['day'],ceilings.get(n,p.START))
    for n,end in sorted(ceilings.items()):
        for window in index['observations'].get(str(n),{}).get('windows',[]):
            if window['day_start']<=end:
                chosen[window['path']].append((n,window))
    fetched=defaultdict(dict)
    audited=[]
    schema=None
    read_bytes=0
    for ref in refs:
        path=Path(ref['path'])
        commit=p.document(commit_refs[path.stem])
        records=commit['records']
        p.need(commit['one_row_group_per_native'] is True and commit['typed_roundtrip'] is True
               and commit['facts']==ref and commit['run_id']==index['run_id']
               and commit['rows']==sum(r['rows'] for r in records.values()),'D77_ACCEPTED_COMMIT_WIRE')
        raw,_=p.read(path,ref,role='prepared_quote_part',cap=8*p.MIB)
        read_bytes+=len(raw)
        p.need(read_bytes<=p.BODY_CAP-meta['qual_npz']['bytes'],'EXACT_ADOPTED_PREPARED_BODY_CAP')
        with ExitStack() as stack:
            pf=pq.ParquetFile(pa.BufferReader(raw),pre_buffer=False)
            stack.callback(pf.close)
            p.need(len(pf.schema_arrow)==37 and pf.num_row_groups==len(records)
                   and sum(pf.metadata.row_group(i).num_rows for i in range(pf.num_row_groups))==commit['rows'],
                   'D77_PHYSICAL_CONTAINER_SCHEMA_AND_COUNTS')
            if schema is None:
                schema=pf.schema_arrow
            else:
                p.need(pf.schema_arrow.equals(schema,check_metadata=True),'EXACT_D77_SCHEMA_NO_DRIFT')
            by_group={r['cache_row_group']:int(n) for n,r in records.items()}
            p.need(set(by_group)==set(range(pf.num_row_groups)),'COMPLETE_D77_ROW_GROUP_MAPPING')
            for native,w in sorted(chosen[str(path)],key=lambda a:a[1]['cache_row_group']):
                rg=w['cache_row_group']
                signed=records[str(native)]
                p.need(by_group[rg]==native and w['part_sha256']==ref['sha256'] and all(w[k]==signed[k] for k in signed),
                       'EXACT_NATIVE_INDEX_AND_COMMIT_FRAME')
                p.need(0<pf.metadata.row_group(rg).total_byte_size<=8*p.MIB,'BOUNDED_FRAME_DECODE')
                table=pf.read_row_group(rg,use_threads=False)
                p.need(len(table)==w['rows'] and table.nbytes<=8*p.MIB and frame.frame_digest(table)==w['hash'],
                       'C89_INDEPENDENT_FULL_D77_FRAME_SHA')
                all_dates=[d.isoformat() for d in table['date'].to_pylist()]
                p.need(all_dates==sorted(set(all_dates)) and (all_dates[0],all_dates[-1])==(w['day_start'],w['day_end'])
                       and set(table['native_security_id'].to_pylist())=={native},'FRAME_IDENTITY_AND_PHYSICAL_ORDER')
                old=fetched[native]
                confirmed=0
                carrier=index['source_carriers'][f"1:{w['source_group']}"]
                for row,d in zip(table.to_pylist(), all_dates,strict=True):
                    if d>ceilings[native]:
                        continue
                    p.need(d not in old and row['source_namespace_id']==1 and row['native_security_id']==native
                           and row['available_at'] is row['published_at'] is row['ordinary_observation_ready'] is None
                           and d in clocks and row['assumed_available_at']==clocks[d]
                           and row['carrier_row_group']==w['source_group']
                           and row['carrier_physical_ordinal']==carrier['start']+row['carrier_row_offset']
                           and 0<=row['carrier_row_offset']<carrier['rows']
                           and all(type(row[k]) is int and row[k]>=0 for k in ('original_row_group','original_row_offset','source_row_id')),
                           'REAL_D77_NATIVE_CARRIER_CLOCK_CONTRACT')
                    value=row['close']
                    p.need(row['close_purpose_quality_ready'] is ((row['field_issue_mask']&776)==0)
                           and row['close_domain_ready'] is (None if value is None else math.isfinite(value) and value>0),
                           'EXACT_CLOSE_QUALITY_DOMAIN_MASK')
                    old[d]=row
                    confirmed+=1
                audited.append(dict(part=ref,cache_row_group=rg,native=native,full_typed_frame_sha256=w['hash'],
                                    opened_row_group_once=True,frame_rows=len(table),decoded_bytes=table.nbytes,
                                    selected_past_rows=confirmed))
                del table
                p.need(p.peak_rss()<1024*p.MIB,'PROCESS_RSS_CAP')
        del raw
    for n,end in ceilings.items():
        observed=fetched[n]
        declared=plan['indexed_first_physical_by_target'][str(n)]
        p.need((min(observed) if observed else None)==(declared if declared and declared<=end else None),
               'OBSERVED_FIRST_DAY_MUST_MATCH_PRE_DECLARED_ARCHIVE')
        p.need(len({(r['original_row_group'],r['original_row_offset'],r['source_row_id']) for r in observed.values()})
               ==len(observed),'PHYSICAL_SOURCE_LOCATOR_COLLISION')
    return fetched,audited


def main():
    p.need(not (p.HERE/'EXPECTED_READY.json').exists() and not (p.HERE/'QUOTE_READ_STARTED.json').exists(),
           'NO_SECOND_AUTHORIZED_MARKET_READ')
    import shutil
    p.need(shutil.disk_usage(p.HERE).free>=8*2**30+64*p.MIB,'OUTPUT_DISK_RESERVE_BEFORE_MARKET_READ')
    raw,prespec=p.read(p.HERE/'PRESPECIFIED_READY.json')
    p.need(prespec['sha256']==PRESPEC_SHA,'FROZEN_PREQUOTE_COORDINATES')
    plan=json.loads(raw)
    del raw
    p.need(plan['status']=='PRESPECIFIED_BEFORE_MARKET_PARTS' and plan['quote_part_reads']==0,
           'BEFORE_QUOTE_SAMPLE_FREEZE')
    adoption,meta=p.controls()
    p.need(plan['quote_parts']==meta['parts'] and plan['mask']==meta['qual_npz'],'UNALTERED_PREQUOTE_READSET')
    c_mask,c_pin=p.read(C_MASK)
    c=json.loads(c_mask)
    p.need(c_pin['sha256']==C_MASK_SHA and c['quote_body_reads']==c['formula_calls']==0 and c['targets']==plan['targets']
           and c['target_sha256']==plan['target_sha256'] and c['component_keys']==plan['component_keys']
           and c['bucket_counts']==plan['qualification_states'],'EXACT_SEPARATE_C_MASK_AGREEMENT')
    clocks=p.calendar(meta)
    dates=list(clocks)
    positions={d:i for i,d in enumerate(dates)}
    index=p.document(meta['native_index'])
    core=load_public(B129,B129_SHA,'_independent_b129_literals')
    frame=load_public(C89,C89_SHA,'_independent_c89_d77_frame_hash')
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    p.store(p.HERE/'QUOTE_READ_STARTED.json',dict(pid=os.getpid(),before_price_read=prespec,
             allowed_container_count=10,original_source_reads=0,effects=False))
    try:
        fetched,audited=read_selected(meta,plan,index,clocks,frame)
        results=[]
        stc=[]
        leaves=[]
        for row in plan['coordinates']:
            n,day,seed=row['native'],row['day'],row['indexed_first_day']
            cutoff=datetime.fromisoformat(plan['appointments'][day]['score_at'])
            for sid in row['source_ids']:
                z=derive(sid,n,day,seed,dates,positions,fetched[n],clocks,cutoff,core)
                seq=z.pop('dependencies')
                leaf_ref=p.digest(seq)
                key=[day,f'SHARADAR:{n}',sid,'outReal']
                # Retain actual ordered dependent source positions and their modeled clock status.
                leaves.append(dict(key=key,sha256=leaf_ref,ordered_close_role_dependencies=seq))
                bound=dict(key=key,reason_labels=row['reasons'],signal_available_at=cutoff.isoformat(),
                           qualification_asof_at=clocks[day].isoformat(),actual_available_at=None,
                           actual_published_at=None,ordered_dependency_sha256=leaf_ref,
                           dependency_count=len(seq),seed_boundary_is_ipo=False,**z)
                if sid==p.STC:
                    stc.append(bound|{'profile':adoption['method_profiles']['stc_explicit'],
                          'value_certificate_check':'FINITE requires prefix identity + 256-bit certified enclosure + valid binding',
                          'independent_numerical_value_claim':False})
                else:
                    results.append(bound|{'profile':adoption['method_profiles']['finite_sources' if sid=='TALIB::SMA' else 'ordinary_recursive']})
        p.need(len(results)==42 and len(stc)==14 and len(leaves)==56 and
               len({tuple(x['key']) for x in results+stc})==56,'SAME_PREREGISTERED_COORDINATES_ALL_OUTCOMES')
        p.need(all(x['state']=='SOURCE_NULL' for x in results if 'GENUINE_NO_OBSERVATION_BY_ENDPOINT' in x['reason_labels']),'KEEP_GENUINE_MISSING_HISTORY')
        leaf_pin=p.store(p.HERE/'ordered_sample_dependencies.json',leaves)
        io_pin=p.store(p.HERE/'read_ledger.json',dict(mask_prior_stage=plan['read_ledger'],oracle_stage=p.LEDGER,
                      frame_verification=audited,physical_body_bytes=p.BODY_CAP,
                      quote_container_opens=sum(x['role']=='prepared_quote_part' for x in p.LEDGER),
                      physical_qualification_mask_opens=sum(x['role']=='qualification_mask' for x in plan['read_ledger']),
                      quote_row_group_decodes=len(audited),raw_archive_opens=0,peak_rss_bytes=p.peak_rss(),threads=2))
        ready=dict(status='FROZEN_INDEPENDENT_PRICE_EXPECTED',mode='prepared_real',year=p.YEAR,bucket=p.BUCKET,
                   origin='REAL',before_production=True,effects=False,prespecified=prespec,component_count=316,
                   component_keys=plan['component_keys'],component_key_sha256=plan['component_key_sha256'],
                   target_sha256=plan['target_sha256'],confirmed_c_mask=c_pin,
                   absent_history_component_keys=plan['true_no_history_component_keys'],
                   absent_history_coordinates=plan['true_no_history_pairs'],
                   seed_profile=adoption['method_profiles']['ordinary_recursive'],
                   stc_profile=adoption['method_profiles']['stc_explicit'],expected_rows=results,
                   stc_boundary_and_certificate_only=stc,stc_independent_finite_value_count=0,
                   ordered_dependencies=leaf_pin,read_ledger=io_pin,tolerance=TOLERANCE,
                   counts=dict(Counter(x['state'] for x in results)),full_structure_separate_from_sample=True)
        pin=p.store(p.HERE/'EXPECTED_READY.json',ready)
        print(json.dumps(dict(pid=os.getpid(),ready=pin,keys=ready['component_keys'],sample_counts=ready['counts'],
                   stc_counts=dict(Counter(x['state'] for x in stc)),decoded_frames=len(audited),
                   peak_rss_bytes=p.peak_rss()),ensure_ascii=False),flush=True)
    finally:
        p.store(p.HERE/'ORACLE_TERMINAL_READS.json',dict(pid=os.getpid(),read_ledger=p.LEDGER,
               quote_parts_opened=sum(x['role']=='prepared_quote_part' for x in p.LEDGER),peak_rss=p.peak_rss(),
               ready_exists=(p.HERE/'EXPECTED_READY.json').exists(),effects=False))

if __name__=='__main__':
    main()
