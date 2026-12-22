"""C76 independent one-pass input-QA and owned recovery cache."""
from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from hashlib import sha256
from io import BytesIO, TextIOWrapper
import csv
import gzip
import json
import math
import os
from pathlib import Path
import resource
import sys
import time
import traceback

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
N=H.parent
A=N/'A_MONTH61校准输入物化_v68'
M=A/'materialized_v1'
C=N/'C_A67_A68月度61校准独验准备_v75'
A67=N/'A_正式月度61精确预热物理计划_v67'
A_SHA='7479dc9027569d80b5a0a70dd3e219869d06f5006d1ca7dcd37604086cd89f55'
C_SHA='8ad0676bb8c03afcf3a86c2de488ad3c3810bf1601e84191bc96c7574fef4d40'
COLS=('high','low','close','closeadj','closeunadj','volume')
MASK=dict(zip(COLS,(898,900,776,800,832,784)))
MIB=1<<20


def canon(x):
    return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def pin(p,b):
    return dict(path=str(p),sha256=sha256(b).hexdigest(),bytes=len(b))


def save(name,obj):
    f=H/name
    body=canon(obj)+b'\n'
    with f.open('xb') as stream:stream.write(body)
    return pin(f,body)


def stamp(text):
    t=datetime.fromisoformat(text)
    assert t.utcoffset() is not None
    return t


def identity(p):
    s=Path(p).stat()
    return [s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns]


class Reader:
    def __init__(self):
        self.led={}
        self.byte=Counter()
    def buffer(self,p,expected,lane='control'):
        p=Path(p)
        assert p not in self.led
        assert p.is_relative_to(A) or (lane=='control' and (p.is_relative_to(C) or p.is_relative_to(A67)
            or p.name=='source_descriptor.json'))
        stat=identity(p)
        size=stat[2]
        h=expected if isinstance(expected,str) else expected['sha256']
        assert not isinstance(expected,dict) or expected['bytes']==size
        cap=32*MIB if lane=='control' else 128*MIB
        assert self.byte[lane]+size<=cap
        raw=p.read_bytes()
        actual=pin(p,raw)
        self.led[p]=dict(actual,lane=lane,opens=1)
        self.byte[lane]+=len(raw)
        assert len(raw)==size and actual['sha256']==h and identity(p)==stat,p
        return raw


def payload_digest(table,fields):
    digest=sha256()
    for name in fields:
        a=table[name].combine_chunks()
        t=a.type
        digest.update(json.dumps([name,str(t),len(a)],ensure_ascii=False).encode()+b'\n')
        null=pc.is_null(a).to_numpy(zero_copy_only=False)
        digest.update(np.packbits(null,bitorder='little').tobytes())
        if pa.types.is_string(t):
            digest.update(json.dumps(a.to_pylist(),ensure_ascii=False,separators=(',',':')).encode())
        else:
            if pa.types.is_timestamp(t):a=pc.cast(a,pa.int64())
            elif pa.types.is_date32(t):a=pc.cast(a,pa.int32())
            fill=False if pa.types.is_boolean(a.type) else 0
            digest.update(pc.fill_null(a,fill).to_numpy(zero_copy_only=False).tobytes())
        digest.update(b'\n')
    return digest.hexdigest()


def schedule(raw):
    with gzip.GzipFile(fileobj=BytesIO(raw)) as g:
        rows=[(r['session_date'],stamp(r['close'])) for r in csv.DictReader(TextIOWrapper(g,encoding='utf-8'))]
    assert len(rows)==len({d for d,_ in rows}) and rows==sorted(rows)
    return {d:t2 for (d,_),(_,t2) in zip(rows,rows[1:])}


def prebody(reader):
    m=json.loads(reader.buffer(A/'delivery_manifest.json',A_SHA))
    a={p['relative_path']:p for p in m['files']}
    c=json.loads(reader.buffer(C/'delivery_manifest.json',C_SHA))
    q={r['relative_path']:r for r in c['members']}
    def get(name):
        return json.loads(reader.buffer(A/name,a[name]))
    cs=json.loads(reader.buffer(C/'expected_scope.json',q['expected_scope.json']))
    keys=json.loads(reader.buffer(C/'expected_keys.json',q['expected_keys.json']))
    target=get('materialized_v1/targets.json')
    prep=get('materialized_v1/prepared_manifest.json')
    cc=get('materialized_v1/CACHE_COMPLETE.json')
    cv=get('materialized_v1/conversion_contract.json')
    io=get('materialized_v1/source_io.json')
    ccov=get('materialized_v1/coverage_267_targets.json')
    typed=get('materialized_v1/prebody_typed.json')
    over=get('materialized_v1/prebody_overlay.json')
    x={Path(p['path']).name:p for p in m['external_controls']}
    desc=json.loads(reader.buffer(x['source_descriptor.json']['path'],x['source_descriptor.json']))
    plan=json.loads(reader.buffer(x['calibration_scope_and_execution.json']['path'],x['calibration_scope_and_execution.json']))
    assert sha256(canon(keys)).hexdigest()==target['expected_key_sha256']==cs['key_hashes']['all']
    assert cv['source_file']==desc['source'] and cv['published_at'] is cv['available_at'] is None and cv['not_historical_strict_pit']
    assert cv['pricing']=={'close':'USD/fixed-snapshot split-adjusted share','high':'USD/fixed-snapshot split-adjusted share',
        'low':'USD/fixed-snapshot split-adjusted share','closeunadj':'USD/event-date share',
        'closeadj':'split+cash-dividend+spinoff-adjusted snapshot USD/share','volume':'fixed-snapshot split-adjusted shares'}
    assert cc['complete'] and cc['priced_observations']==260754 and cc['expected_targets']==267 and cc['planned_formula_key_slots']==16287
    assert cc['formula_calls']==prep['formula_runs']==0 and cc['run_id']==prep['run_id']==target['run_id']==io['run_id']==ccov['run_id']
    assert len(keys)==16287 and len({tuple(k) for k in keys})==len(keys) and set(cs['source_ids'])==set(target['source_ids'])
    want={(p,n) for p,n,_,_ in keys}
    seen=set()
    for t in target['targets']:
        key=t['period_id'],t['native_security_id']
        assert key in want and key not in seen
        seen.add(key)
        c=cs['clocks'][key[0]]
        assert t['actual_published_at'] is None and t['raw_keys']==61 and t['observation_end']==c['observation_end']
        assert stamp(t['score_at'])==stamp(t['qualification_model_clock'])==stamp(c['score_at'])
        assert stamp(c['b53_close'])+timedelta(seconds=1)==stamp(t['score_at'])
        assert t['origin']==('B5_ORDINARY_OVERLAY' if str(key[1]) in cs['overlay_periods'] else 'TYPED_BUCKET8')
    assert seen==want and len(seen)==267
    assert target['max_observation_end_by_native']=={k:v['last_selected_observation'] for k,v in cs['native_observation_caps'].items()}
    assert cv['pre_separation_unassigned_rows_excluded']==55
    assert len(io['sources'])==2 and any('quarantine' in s or 'pre' in s for s in io['scope_excluded'])
    for proof, ledger,lane in zip((typed,over),io['sources'],('typed','overlay'),strict=True):
        assert proof['body_bytes_before_proof']==0 and proof['source']==ledger['path']
        assert identity(ledger['path'])==proof['identical_source_stat']==ledger['before']==ledger['after']
        spans=sorted((r['offset'],r['compressed_bytes']) for g in proof['groups'] for r in g['columns'])
        actual=sorted((r['offset'],r['bytes']) for r in ledger['events'] if r['phase']=='body')
        assert spans==actual and len(spans)==len(set(spans))
        assert sum(z for _,z in spans)==ledger['body_bytes']==proof['projected_compressed_cap']
        assert ledger['body_bytes']==(25098325 if lane=='typed' else 34813)
    route=plan['expected_input_readset']['typed_bucket']
    assert route['path']==typed['source'] and route['physical_group_indexes']==[g['group'] for g in typed['groups']]
    assert route['projected_compressed_bytes']==typed['projected_compressed_cap']
    return a,cs,target,prep,desc,cv,ccov


def parts(reader,a,cs,target,prep,desc,cv,ccov):
    ref={}
    for entry in prep['public_references']:
        rel='materialized_v1/'+entry['relative_path']
        p=A/rel
        assert p==Path(entry['path']) and a[rel]['sha256']==entry['sha256']
        ref[p.name]=reader.buffer(p,a[rel],'cache')
    ready=schedule(next(v for k,v in ref.items() if k.endswith('.gz')))
    for t in target['targets']:
        assert ready[t['observation_end']]+timedelta(seconds=1)==stamp(t['score_at'])
    own=H/'verified_observations.parquet'
    by_native=defaultdict(dict)
    logical=set()
    carrier=set()
    orig=set()
    prefix=desc['source_row_group_prefix']
    end=desc['source']['source_rows']
    qual=Counter()
    ns_counts=Counter()
    opens=Counter()
    join=Counter()
    writer=None
    try:
        for entry in prep['output_parts']:
            pp=entry['payload']
            rel='materialized_v1/'+pp['relative_path']
            p=A/rel
            c=rel.removesuffix('.parquet')+'.commit.json'
            assert p==Path(pp['path']) and a[rel]['sha256']==pp['sha256'] and a[rel]['bytes']==pp['bytes']
            assert json.loads(reader.buffer(A/c,a[c]))==entry
            b=reader.buffer(p,pp,'cache')
            t=pq.ParquetFile(pa.BufferReader(b)).read(use_threads=False)
            opens['arrow_bytes']+=t.nbytes;opens['parts']+=1
            assert reader.byte['cache']+opens['arrow_bytes']<=128*MIB
            assert len(t)==entry['selected_rows']
            assert payload_digest(t,t.column_names)==entry['logical_row_and_value_sha256']
            assert payload_digest(t,COLS)==entry['price_values_exact_sha256']
            assert t['published_at'].null_count==t['available_at'].null_count==len(t)
            assert all(t.schema.field(f).type==pa.float64() for f in COLS)
            if writer is None:writer=pq.ParquetWriter(own,t.schema,compression='zstd')
            ns=2 if entry['source']=='overlay' else 1
            ns_counts[entry['source']]+=len(t)
            for batch in t.to_batches(max_chunksize=4096):
                for r in batch.to_pylist():
                    n=r['native_security_id'];d=r['date'].isoformat();o=r['source_row_id']
                    rg=r['carrier_row_group'];off=r['carrier_row_offset'];co=r['carrier_physical_ordinal']
                    at=r['assumed_available_at']
                    assert n>0 and 0<=o<end and (n,d) not in logical and o not in orig
                    assert r['source_namespace_id']==ns and (ns,co) not in carrier and rg==entry['group']
                    assert type(off)is int and 0<=off<entry['source_group_rows'] and co==entry['initial_carrier_rg_ordinal']+off
                    r0=bisect_right(prefix,o)-1
                    assert (r0,o-prefix[r0])==(r['original_row_group'],r['original_row_offset'])
                    native=cs['native_observation_caps'][str(n)]
                    assert '1997-12-31'<=d<=native['last_selected_observation'] and d in ready
                    assert r['ordinary_observation_ready'] is (True if ns==2 else None)
                    if ns==2:
                        assert native['ordinary_observation_start']<=d and n in (641563,641950)
                        assert cv['carrier_namespace']['2']['mappings'][str(n)]['source_ticker']==r['ticker']
                    else:assert n not in (641563,641950)
                    assert at is None or at==ready[d]
                    join['assumed_nonnull' if at else 'assumed_unknown']+=1
                    used={}
                    for f in COLS:
                        x=r[f];q=r['field_issue_mask']
                        quality=None if q is None else not bool(q&MASK[f])
                        ident=None if x is None else math.isfinite(x) and (x>=0 if f=='volume' else x>0)
                        assert quality is r[f+'_purpose_quality_ready'] and ident is r[f+'_domain_ready']
                        state='SOURCE_NULL' if x is None else 'KNOWN_INVALID' if ident is False or quality is False else 'UNKNOWN_QUALITY' if quality is None else 'VALID'
                        used[f]=ident is True and quality is True
                        qual[f,state]+=1
                    logical.add((n,d));orig.add(o);carrier.add((ns,co))
                    by_native[n][d]=(o,[ns,rg,off,co],at,used)
            writer.write_table(t)
            print(f'PART {entry["source"]}/{entry["group"]} rows={len(t)}',flush=True)
    finally:
        if writer is not None:writer.close()
    assert ns_counts=={k:v['rows'] for k,v in prep['counts_by_namespace'].items()} and len(orig)==len(logical)==len(carrier)==260754
    assert {str(k):len(v) for k,v in by_native.items()}==prep['obs_by_id'] and len(by_native)==90 and opens['parts']==14
    cross=len({c for ns,c in carrier if ns==1}&{c for ns,c in carrier if ns==2})
    for t,e in zip(target['targets'],ccov['targets'],strict=True):
        n=t['native_security_id'];d=t['observation_end'];score=stamp(t['score_at'])
        inventory=by_native[n]
        dates=[k for k in sorted(inventory) if k<=d]
        ok=[k for k in dates if inventory[k][2] is not None and inventory[k][2]<=score]
        assert len(dates)==e['shared_prefix_observed_rows'] and len(ok)==e['shared_prefix_assumed_available_rows']
        assert {f:sum(inventory[k][3][f] for k in ok) for f in COLS}==e['shared_prefix_usable_rows_by_field']
        if d in inventory:
            o,c,at,q=inventory[d]
            assert e['exact_endpoint_locator']==dict(original_parquet_row_ordinal=o,carrier=c,assumed_available_at=at.isoformat() if at else None,purpose_and_domain_ready=q)
        else:assert e['exact_endpoint_locator'] is None
    assert own.stat().st_size<16*MIB
    with own.open('rb') as s: h=__import__('hashlib').file_digest(s,'sha256').hexdigest()
    return dict(parts=opens['parts'],arrow=opens['arrow_bytes'],rows=len(logical),natives=len(by_native),namespaces=ns_counts,
        equal_carrier_ordinal_across_namespaces=cross,qualified_targets=len(ccov['targets']),
        quality={f+':'+s:v for (f,s),v in qual.items()},clock_counts=dict(join),
        owned_cache=dict(path=str(own),bytes=own.stat().st_size,sha256=h),
        targets=save('targets_owned.json',target),source_namespaces=save('source_namespaces.json',cv),
        reference_paths=list(ref), unassigned_preseparation_body_opens=0,actual_publications=0)


if __name__=='__main__':
    start=time.monotonic();reader=Reader(); rc=2; result={}
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    print(f'START C76 input pid={os.getpid()}',flush=True)
    try:
        result=parts(reader,*prebody(reader))
        rc=0
    except Exception:
        result['failure']=traceback.format_exc()
        print(result['failure'],flush=True)
    finally:
        result.update(pid=os.getpid(),exit_code=rc,peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
          elapsed=time.monotonic()-start,reads=list(reader.led.values()),bytes_by_lane=reader.byte,raw_source_opens=0,source_stat_only=True,
          candidate_bodies=0,labels=0,effects=0)
        save('input_receipt.json',result)
        print(f'END input pid={os.getpid()} exit={rc} rows={result.get("rows")}',flush=True)
    sys.exit(rc)
