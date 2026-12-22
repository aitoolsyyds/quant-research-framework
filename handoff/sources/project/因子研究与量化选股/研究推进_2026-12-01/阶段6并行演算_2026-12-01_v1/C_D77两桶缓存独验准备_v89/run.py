"""Independent D77 cache acceptance. No original typed file or footer is opened."""
from collections import Counter
from datetime import date,datetime
from hashlib import sha256
from pathlib import Path
import csv
import gzip
import io
import json
import os
import re
import resource
import shutil
import sys
import time
import traceback

for v in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','VECLIB_MAXIMUM_THREADS','MKL_NUM_THREADS','POLARS_MAX_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[v]='2'
import numpy as np
import pyarrow as pa
from verify_frame import require,scan_verified_shard

H=Path(__file__).resolve().parent
N=H.parent
BOARD=N.parents[1]
D77=N/'D_桶35与44共享价量实际准备_v77'
D74=N/'D_其余63桶价量共享缓存准备_v74'
G2=N.parent/'阶段5顺序数据验收/G2_既有行情注册适配_v1/source_descriptor.json'
P77='2a78e2a59c07116b69c71657bfa4c9bebeef6546750e481db84ce9ba1bf1d63d'
PR='4672ac12721d4ec08c5e04e5870fd3b1472fb27685adbbcd0c389ed114257674'
PC='6c30d3173d69c46b97a37515d089bb1fa9a593b84a64eef40f6de1f7333f70c0'
PREINSPECT={'INPUT_DATA_MANIFEST.json','INPUT_COMPLETE.json','native_census.json','source_read_ledger.json','input_contract.json'}
CAP={'encoded':256*2**20,'control':64*2**20,'rss':2**30,'disk':8*2**30}
OUT={'checks':{},'buckets':{},'denied_opens':[]}
READS={}
ALLOWED={}
COUNT=Counter()
OPEN=None
cache={}


def ident(path):
    s=Path(path).stat()
    return [s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns]


def audit(event,args):
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):return
    p=Path(os.fsdecode(args[0])).resolve()
    if not p.is_relative_to(BOARD) or p.is_relative_to(H) or '.venv-qlib' in p.parts or '.venv' in p.parts:
        return
    if p==OPEN and not (args[2]&(os.O_WRONLY|os.O_CREAT|os.O_TRUNC|os.O_RDWR)):return
    OUT['denied_opens'].append(str(p))
    raise RuntimeError('outside D77 exact QA readset: '+str(p))


def bind(pin,kind):
    global OPEN
    p=Path(pin['path'])
    k=str(p)
    if k in READS:
        raise ValueError('file already read '+p.name)
    before=ident(p)
    require(p.resolve()==p and ('bytes' not in pin or before[2]==pin['bytes']),'stat mismatch '+p.name)
    require(kind!='encoded' or ALLOWED.get(k)==pin,'cached Parquet allowlist')
    require(COUNT[kind]+before[2]<=CAP[kind],kind+' cap')
    entry=dict(path=k,kind=kind,opens=0,bytes=0)
    READS[k]=entry
    OPEN=p
    try:
        with p.open('rb') as f:
            entry['opens']=1
            b=f.read(before[2]+1)
    finally:
        OPEN=None
    entry.update(bytes=len(b),sha256=sha256(b).hexdigest())
    COUNT[kind]+=len(b)
    require(len(b)==before[2] and ident(p)==before and entry['sha256']==pin['sha256'],
            'content or identity drift '+p.name)
    return b


def read_control(pin):
    k=pin['path']
    if k not in cache:cache[k]=json.loads(bind(pin,'control'))
    if READS[k]['sha256']!=pin['sha256'] or 'bytes' in pin and READS[k]['bytes']!=pin['bytes']:
        raise ValueError('differing alias control pin')
    return cache[k]


def check(k,condition,data=None):
    OUT['checks'][k]=dict(passed=bool(condition),evidence=data)
    require(condition,k)


def read_directory():
    manifest=read_control(dict(path=str(D77/'delivery_manifest.json'),bytes=30588,sha256=P77))
    own={k:(bind(v,'control') if k in ('README.md','readback.py') else read_control(v)) for k,v in manifest['members'].items()}
    controls=own['preflight.json']
    p=read_control(controls['plan'])
    contract=read_control({'path':str(D74/'prepared_contract.json'),'bytes':8323,'sha256':PC})
    d62=read_control(p['d62_readset'])
    original=read_control(dict(path=str(G2),sha256=PR))
    prefix=np.array(original['source_row_group_prefix'],dtype=np.int64)
    cal=gzip.decompress(bind(p['calendar'],'control'))
    days=[];closes=[]
    for r in csv.DictReader(io.StringIO(cal.decode())):
        days.append((date.fromisoformat(r['session_date'])-date(1970,1,1)).days)
        closes.append(int(datetime.fromisoformat(r['close']).timestamp())*10**9)
    controls={o['path']:o for o in manifest['linked_owned_outputs'] if o['path'].endswith('.json')}
    ALLOWED.update({o['path']:o for o in manifest['linked_owned_outputs'] if o['path'].endswith('.parquet')})
    roots={str(D74/f'bucket_{b:02d}_input_v1') for b in (35,44)}
    check('exact_bound_two_cache_roots_and_80_pins',len(controls)==58 and len(ALLOWED)==22
         and sum(v['bytes'] for v in [*controls.values(),*ALLOWED.values()])==108738750
         and {str(Path(k).parent.parent) for k in ALLOWED}==roots
         and all(any(Path(k).is_relative_to(a) for a in roots) for k in controls))
    OUT['prior_control_metadata_preinspection']=[{'path':k,'body_bytes':v['bytes'],'scope':'linked JSON metadata only',
       'captured_same_buffer_sha':False} for k,v in controls.items()
        if Path(k).parent.name=='bucket_35_input_v1' and Path(k).name in PREINSPECT]
    # Audit producer receipts in memory before opening any of the 22 cache Parquets.
    docs={k:read_control(v) for k,v in controls.items()}
    return p,contract['storage']['exact_schema'],{v['pin']['bucket']:v for v in d62['physical_parts'] if v['pin']['bucket'] in (35,44)},prefix,np.array(days),np.array(closes),docs


def source_receipt(bucket,expected,source,ledger,commits):
    b=str(bucket)
    j=ledger['source']
    f=source['source_identity']['footer_span']
    t=[(e['offset'],e['bytes']) for e in j['events'] if e['phase']=='footer']
    assert j['opens']==1 and j['path']==expected['path'] and j['body_bytes']==expected['body_bytes'] and j['footer_bytes']==expected['footer_bytes']
    assert t==[(0,4),(expected['source_stat'][2]-8,8),(f['start'],f['bytes'])]
    assert next(e for e in j['events'] if e['phase']=='footer' and e['offset']==f['start'])['sha256']==f['sha256']
    assert all(re.fullmatch('[0-9a-f]{64}',e['sha256']) for e in j['events'])
    selected={g['source_group']:g['rows'] for g in commits}
    read_rows=0
    requested=Counter()
    for g,h in zip(source['groups'],j['groups'],strict=True):
        rg=g['row_group']
        assert rg==h['source_group'] and g['rows']==h['source_rows'] and h['selected_rows']==selected[rg]
        for a,z,_ in g['chunks'].values():requested[(a,z-a)]+=1
        read_rows+=g['rows']
    body=Counter((e['offset'],e['bytes']) for e in j['events'] if e['phase']=='body')
    check(b+':independent_read_ledger_exact_14_column_ranges',body==requested and read_rows==expected['physical_rows']
          and not any(ledger[k] for k in ('formula_calls','legacy_B5_or_overlay_opens','original_vendor_archive_opens','source_whole_file_hash')))
    return dict(source_one_open=j['opens'],producer_raw_body_bytes=j['body_bytes'],producer_footer_bytes=j['footer_bytes'],
                producer_events=sum(body.values()),source_physical_rows=read_rows,our_original_source_opens=0)


def spine(bucket,p,d62,docs):
    d=D74/f'bucket_{bucket:02d}_input_v1'
    read=lambda name: docs[str(d/name)]
    manifest=read('INPUT_DATA_MANIFEST.json')
    complete=read('INPUT_COMPLETE.json')
    idx=read('native_index.json')
    census=read('native_census.json')
    contract=read('input_contract.json')
    ledger=read('source_read_ledger.json')
    expected=p['buckets'][str(bucket)]
    check(f'{bucket}:independent_manifest_and_actual_clocks_scope',
          manifest['source_body_read_once'] and manifest['no_fallback_to_source'] and complete['formula_calls']==0
          and manifest['run_id']==complete['run_id']==idx['run_id']==census['run_id']==ledger['run_id']
          and manifest['bucket']==complete['bucket']==bucket and contract['actual_available_at'] is contract['actual_published_at'] is None
          and contract['base_only'] is True and contract['overlay_namespace_2_used'] is False and not contract['provider_full_domain_certified'])
    commits=[]
    for g in complete['source_groups']:
        x=docs[g['commit']['path']]
        check(f'{bucket}:cache_frame_commit_{x["source_group"]}',
          x['facts']==g['facts']==ALLOWED[g['facts']['path']]
          and x['run_id']==idx['run_id'] and len(x['records'])>0
          and g['rows']==x['rows'] and x['typed_roundtrip'])
        commits.append(x)
    evidence=source_receipt(bucket,expected,d62,ledger,commits)
    carrier={g['row_group']:dict(row_group=g['row_group'],start=g['file_row_start'],rows=g['rows'])
             for g in d62['groups']}
    check(f'{bucket}:typed_physical_carrier_geometry_exact',{f'1:{j}':{'start':g['start'],'rows':g['rows']} for j,g in carrier.items()}==idx['source_carriers'])
    check(f'{bucket}:known_candidate_noobservation_vs_unresolved',
          set(map(int,idx['observations']))|set(idx['natives_without_observations'])|set(idx['native_coverage_unresolved'])
          ==set(expected['candidate_ids']) and not idx['native_coverage_unresolved'] and not idx['provider_only_observations'])
    return commits, idx, evidence, carrier, expected, complete, census


def inspect_bucket(bucket,prepared,days,closes,schema,original):
    commits,idx,evidence,carrier,expected,complete,census=prepared
    pp=[[],[],[],[]]
    total=Counter()
    for c in commits:
        pn=c['facts']
        payload=bind(pn,'encoded')
        stats,axes=scan_verified_shard(payload,c,idx,bucket,schema,set(expected['candidate_ids']),original,
                         carrier[c['source_group']],days,closes)
        READS[pn['path']].update(decodes=stats['frames'],decoded_arrow=stats['decoded_arrow'],rows=stats['rows'])
        total.update(stats)
        for a,v in zip(pp,axes,strict=True):a.append(v)
        require(rss()<CAP['rss'],'RSS cap after one shard')
        print(f'C89 bucket {bucket} RG {c["source_group"]} rows {total["rows"]} frames {total["frames"]}',flush=True)
    n,d,s,cr=map(np.concatenate,pp)
    row_key=np.left_shift(n.astype(np.int64),16)|d.astype(np.int64)
    check(f'{bucket}:global_date_source_carrier_uniqueness',
          all(len(np.unique(v))==len(n) for v in (row_key,s,cr)))
    actual=set(n.tolist())
    expected_axis=set(expected['candidate_ids'])
    missing=set(idx['natives_without_observations'])
    check(f'{bucket}:all_natives_coverage_and_expected_observation_total',
          actual==set(map(int,idx['observations'])) and not actual&missing and actual|missing==expected_axis
          and len(n)==complete['observations']==total['rows'])
    census_totals=Counter()
    for r in census['rows']:census_totals.update(r['counts'])
    check(f'{bucket}:all_source_census_in_and_after_range',census_totals=={
          'CANONICAL_A66:IN_RANGE':len(n),'CANONICAL_A66:AFTER':evidence['source_physical_rows']-len(n)})
    OUT['buckets'][str(bucket)]=dict(total,candidates=len(expected_axis),observed_natives=len(actual),
          known_typed_base_unobserved=len(missing),**evidence)
    return s


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def main():
    check('disk_reserve_8GiB',shutil.disk_usage(H).free>=CAP['disk'])
    p,schema,sources,prefix,days,closes,docs=read_directory()
    origin=(prefix[:-1],np.diff(prefix))
    assert len(prefix)==373 and prefix[0]==0 and prefix[-1]==45635360
    prep={b:spine(b,p,sources[b],docs) for b in (35,44)}
    print('C89 exact metadata checks complete opening 22 cache files',flush=True)
    global_source=np.concatenate([inspect_bucket(b,prep[b],days,closes,schema,origin) for b in (35,44)])
    check('two_bucket_G2_original_ordinal_union_unique',len(np.unique(global_source))==len(global_source))
    check('real_1359994_rows_and_7072_full_native_frames',sum(x['rows'] for x in OUT['buckets'].values())==1359994 and
          sum(x['frames'] for x in OUT['buckets'].values())==7072)
    check('all_22_cached_Parquets_once_and_no_source_reopen',
          len([x for x in READS.values() if x['kind']=='encoded'])==22 and
          all(READS[k]['opens']==1 and READS[k]['bytes']==p['bytes'] for k,p in ALLOWED.items())
          and not OUT['denied_opens'])


if __name__=='__main__':
    tag=sys.argv[1] if len(sys.argv)>1 else 'run1'
    if not tag.isalnum() or (H/f'{tag}_result.json').exists():raise ValueError('unique run id')
    t=time.monotonic()
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    code=1
    print(f'C89 START PID {os.getpid()}',flush=True)
    sys.addaudithook(audit)
    try:
        main()
        code=0
    except BaseException as e:
        OUT['error']=repr(e)
        traceback.print_exc()
    finally:
        OUT.update(pid=os.getpid(),exit=code,elapsed_seconds=time.monotonic()-t,peak_rss_bytes=rss(),counts=COUNT,
            read_ledger=READS,threads=2,our_original_source_body_opens=0,other_bucket_payload_reads=0,
            factor_label_effect_calls=0)
        (H/f'{tag}_result.json').write_text(json.dumps(OUT,ensure_ascii=False,indent=2,default=str)+'\n')
        print(f'C89 END PID {os.getpid()} exit {code} cache_bytes {COUNT["encoded"]} RSS {rss()}',flush=True)
    sys.exit(code)
