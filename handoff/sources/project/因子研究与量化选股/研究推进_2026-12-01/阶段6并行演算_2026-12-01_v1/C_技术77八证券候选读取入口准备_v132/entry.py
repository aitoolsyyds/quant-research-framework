"""Separate native-first candidate reader; only eight checked owned windows may be opened."""
import argparse
from datetime import date, datetime
from hashlib import sha256
from pathlib import Path
from types import ModuleType
import json
import os
import shutil
import sys

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
FIX=NUM/'C_技术265六日固定参考边界修复_v127'
RUN=FIX/'real_reference_v1'
PUBLIC_PLAN=NUM/'C_技术265六日两桶校准入口准备_v125/readset.json'
ORACLE_SCOPE=NUM/'C_技术77真实原生起点独立候选准备_v129/candidate_scope.json'
CTL=NUM.parents[1]/'中控/新中控接手_2026-12-01'
FIXED_RELEASE=CTL/'C127六日技术265两桶真实校准放行_v1.json'
ADOPTION=CTL/'C131原生起点适配公开修订中控独立验收_v1.json'
CAPS=dict(owned_checkpoints_encoded_bytes=64<<20,output_bytes=64<<20,rss_bytes=2<<30,
          active_arrow_bytes=256<<20,reserve_bytes=8<<30,threads=2)


def need(p,label):
    if not p:
        raise ValueError(label)


def wire(obj):
    return json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def pin(path,raw):
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def read_exact(desc,path=None,ledger=None):
    actual=Path(desc['path'])
    need(actual.is_absolute() and actual.resolve()==actual and (path is None or actual==path),'EXACT_BOUND_PATH')
    if ledger is not None:
        need(all(x['pin']['path']!=str(actual) for x in ledger),'NO_REPEAT_CHECKPOINT_OPEN')
        ledger.append(dict(pin=desc,returned_encoded_bytes=None,validated=False))
    with actual.open('rb') as file:
        raw=file.read(desc['bytes']+1)
    if ledger is not None:
        ledger[-1]['returned_encoded_bytes']=len(raw)
    need(pin(actual,raw)==desc,'EXACT_BOUND_SHA_OR_BYTES')
    if ledger is not None:
        ledger[-1]['validated']=True
    return raw


def obj(desc,path=None):
    return json.loads(read_exact(desc,path))


def code(desc,label):
    module=ModuleType(label)
    module.__file__=desc['path']
    sys.modules[label]=module
    exec(compile(read_exact(desc),desc['path'],'exec'),vars(module))
    return module


def public(path,digest):
    raw=path.read_bytes()
    need(sha256(raw).hexdigest()==digest,'FROZEN_PUBLIC_CONTROL_DRIFT')
    return json.loads(raw)


def manifest_authority(release,scope,plan,fix_root):
    expected={(s['bucket'],s['native']):s['observation_days'] for s in scope['samples']}
    parts={}
    for row in release['selected_checkpoints']:
        key=(row['bucket'],row['native'])
        need(key in expected and key not in parts and row['observation_days']==expected[key],
             'EXACT_NON_DUPLICATE_8_NATIVE_AXES')
        need(row.get('left_boundary_status') in
             ('REAL_VERIFIED_TYPED_ARCHIVE_BOUNDARY','UNPROVED_LEFT_PREFIX'),'EXPLICIT_REAL_LEFT_EDGE_STATE')
        folder=fix_root/f'bucket_{key[0]}'/'native_checkpoints'/str(key[1])
        need(Path(row['manifest']['path'])==folder/'window_manifest.json' and
             Path(row['body']['path'])==folder/'window.parquet','NO_ARBITRARY_CHECKPOINT_PATH')
        need(type(row['body']['bytes']) is int and 0<row['body']['bytes']<=12<<20
             and type(row['manifest']['bytes']) is int and 0<row['manifest']['bytes']<=1<<20,
             'LEGACY_CHECKPOINT_MAX_BYTES')
        parts[key]=row
    need(len(expected)==len(parts)==8 and sum(map(len,expected.values()))==24 and
         sum(x['body']['bytes'] for x in parts.values())<=CAPS['owned_checkpoints_encoded_bytes'],
         'COMPLETE_8_NATIVE_AND_24_DATE_SCOPE_OR_CAP')
    accepted={(b['bucket'],t['native']):set(t['dates']) for b in plan['expected_bucket_bounds'] for t in b['targets']}
    need(all(set(v)<=accepted[k] for k,v in expected.items()),'C124_ACCEPTED_PER_DATE_ELIGIBILITY')
    return [(k,parts[k]) for k in sorted(parts)]


def input_slice(row,plan,binding,manifest,chronology,ck,body):
    bucket,native=row['bucket'],row['native']
    expected=(bucket,native,list(row['observation_days']))
    qualified=next(t for b in plan['expected_bucket_bounds'] if b['bucket']==bucket
                   for t in b['targets'] if t['native']==native)
    original=next(b for b in plan['expected_bucket_bounds'] if b['bucket']==bucket)
    required_body={k:row['body'][k] for k in ('bytes','sha256')}
    need(manifest['parquet']==required_body and manifest['binding']==binding and
         binding['bucket']==bucket and binding['inputs']==[p['pin'] for p in original['parts']] and
         [x['native'] for x in manifest['natives']]==[native],'EXACT_C127_CHECKPOINT_BINDING')
    result=ck.verify(body,manifest)
    need(list(result)==[native],'EXACT_DECODED_NATIVE')
    observations=result[native]
    need(len(observations)==manifest['natives'][0]['rows'] and
         all(r['source_namespace_id']==1 and r['native_security_id']==native and
             r['published_at'] is r['available_at'] is None and
             qualified['start']<=r['date'].isoformat()<=qualified['end'] for r in observations),
         'BOUND_PHYSICAL_ROWS_SCOPE_OR_ACTUAL_CLOCK')
    dates={r['date'].isoformat() for r in observations}
    need(len(dates)==len(observations),'DUPLICATE_NATIVE_DATES')
    a,b=qualified['start'],qualified['end']
    index={r['date']:i for i,r in enumerate(chronology)}
    need(a=='1997-12-31' and a in index and b in index,'EXACT_FROZEN_CALENDAR_PREFIX')
    cal=chronology[index[a]:index[b]+1]
    need(dates<={r['date'] for r in cal} and set(expected[2])<=set(qualified['dates'])
         and all(x in index and a<=x<=b for x in expected[2]),'OBSERVATION_AND_DECISION_AXIS')
    return observations,cal


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--release',required=True,type=Path)
    parser.add_argument('--release-sha256',required=True)
    args=parser.parse_args()
    rp=args.release.resolve()
    raw=rp.read_bytes()
    need(sha256(raw).hexdigest()==args.release_sha256,'EXACT_RELEASE_PIN')
    release=json.loads(raw)
    self_ready=obj(release['code_ready'],HERE/'CODE_READY.json')
    self_manifest=obj(self_ready['manifest'],HERE/'delivery_manifest.json')
    read_exact(self_manifest['members']['entry.py'],Path(__file__).resolve())
    need(release['status']=='ROOT_RELEASED_C132_EXACT_8_NATIVE_FIRST_CANDIDATE_ONLY' and
         release['caps']==CAPS and release['keys']==2568 and release['effects'] is False
         and release['fixed_reference_keys_distinct']==162108,'EXACT_CANDIDATE_ONLY_AUTHORITY')
    scope=public(ORACLE_SCOPE,'067bd97cb257597b16ee4d7550f19b94d3f3b9d623ea59539340c2f17b814efc')
    plan=public(PUBLIC_PLAN,'2f607ebe12412ed2e4240faf5228d61489003893026bb2daf4ea32fa0c8ad5d0')
    adopted=public(ADOPTION,'a12e5a85b811ada7a05301cb13fd3326a76792ea0f5210a21392a2546639460d')
    fixed_released=obj(release['fixed_execution_release'],FIXED_RELEASE)
    need(release['fixed_execution_release']['sha256']=='c2f652299dc45725f7e31463de2f16319418fe7400afb4a807ec4ad332d1cb8b'
         and fixed_released['readset']==release['fixed_readset'] and Path(release['fixed_readset']['path'])==PUBLIC_PLAN
         and release['fixed_readset']['sha256']=='2f607ebe12412ed2e4240faf5228d61489003893026bb2daf4ea32fa0c8ad5d0',
         'C127_FROZEN_RELEASE_AND_READSET')
    fixed=obj(release['accepted_fixed_READY'],RUN/'READY.json')
    need(fixed['keys']==162108 and fixed['native_first_rows']==0 and fixed['effects'] is False and
         len(fixed['commits'])==2,'FIXED_REFERENCE_FULL_COMPLETION')
    accepted=obj(release['checkpoint_acceptance'])
    need(accepted['status']=='ROOT_ACCEPTED_C132_EXACT_OWNED_CHECKPOINTS' and
         accepted['fixed_READY']==release['accepted_fixed_READY'] and
         accepted['selected_checkpoints']==release['selected_checkpoints'] and
         accepted['qualification_acceptance']==plan['qualification_acceptance'],
         'ROOT_SELECTED_INDEPENDENTLY_ACCEPTED_CHECKPOINT_AUTHORITY')
    for ref,b in zip(fixed['commits'],plan['expected_bucket_bounds'],strict=True):
        commit=obj(ref,RUN/f"bucket_{b['bucket']}"/'COMMIT.json')
        need(commit['keys']==b['keys'] and commit['keys_sha256']==b['keys_sha256'],'FIXED_OUTPUT_AXIS')
    selected=manifest_authority(release,scope,plan,RUN)
    adapter_ready=obj(adopted['code_ready'])
    adapter_manifest=obj(adapter_ready['manifest'])
    a=code(adapter_manifest['members']['adapter.py'],'_c132_c131')
    need(release['stc_profile'] in (None,a.STC_PROFILE),'EXPLICIT_STC_PROFILE_DECISION')
    codec_m=public(FIX/'delivery_manifest.json','9688da083242c62d0e9a31d4c3427e3c42142cbc181339e6a3a4c774dc73dba0')
    codec=code(codec_m['members']['calibrate.py'],'_c132_c127_public_codec')
    mods={x:code(plan['upstream_code'][x],'_c132_'+x) for x in ('b56','bridge','checkpoint','oracle')}
    calendar=codec.as_sessions(read_exact(plan['calendar']))
    appointments={x['observation_session']:x for x in plan['adopted_price_days']}
    rec=[v['source_id'] for v in plan['sources'] if 'prefix_seed_date' in v]
    out=Path(release['out'])
    need(out.resolve()==out and out.parent==HERE and not out.exists(),'EXCLUSIVE_CANDIDATE_OUTPUT')
    need(shutil.disk_usage(HERE).free>=CAPS['reserve_bytes']+CAPS['output_bytes'],'LOCAL_RESERVE')
    out.mkdir()
    openings=[]
    try:
        import pyarrow as pa
        pa.set_cpu_count(2);pa.set_io_thread_count(2)
        api=mods['b56'].NativeAPI(mods['b56'].REAL)
        keys=[]
        files=[]
        for (bucket,native),row in selected:
            m=obj(row['manifest'])
            boundary_binding=m['binding']
            need(boundary_binding['readset']==release['fixed_readset']
                 and boundary_binding['release']==release['fixed_execution_release'],'OWNED_FIXED_RELEASE_BINDINGS')
            data=read_exact(row['body'],ledger=openings)
            source,grid=input_slice(row,plan,boundary_binding,m,calendar,mods['checkpoint'],data)
            del data
            need(pa.total_allocated_bytes()<=CAPS['active_arrow_bytes'] and codec.peak_rss()<=CAPS['rss_bytes'],'RUNTIME_CAP')
            obs,op=mods['bridge'].cache_rows(source,native,(grid[0]['date'],grid[-1]['date']),api,origin=api.origin)
            prov=dict(origin=api.origin,snapshot='B54_REAL_C132_NATIVE_FIRST',calendar_id='B54_REAL_XNAS_C132',
                      open_projection_sha=row['manifest']['sha256'],base_supply_sha=row['body']['sha256'])
            left=row['left_boundary_status']
            boundary=a.Boundary('REAL',native,1,grid[0]['date'],grid[-1]['date'],left,
                'C127_OWNED_CHECKPOINT:'+row['body']['path'],row['body']['sha256'],row['manifest']['sha256'],
                scope['ordered_keys_sha256'])
            apps=[appointments[day] for day in row['observation_days']]
            expected={}
            if left==a.REAL_BOUND and source:
                first=min(r['date'].isoformat() for r in source)
                for app in apps:
                    day=app['observation_session']
                    seq=[slot for slot in grid if first<=slot['date']<=day]
                    if len(seq)>=30:
                        anchor=mods['oracle'].reference(source,seq,datetime.fromisoformat(app['score_at']))
                        expected[day]={k:dict(state=anchor['state'],expected=v) for k,v in anchor['expected'].items()}
            if expected:
                codec.put(out/f'{native}.literal.json',wire(expected))
            result=a.run(api,boundary,grid,obs,op,prov,apps,rec,stc_profile=release['stc_profile'])
            codec.validate_rows(result,plan,expected)
            compressed,canonical=codec.encode_rows(result)
            need(sum(p.stat().st_size for p in out.iterdir())+len(compressed)+(1<<20)<=CAPS['output_bytes'],
                 'CANDIDATE_OUTPUT_CAP')
            files.append(dict(**codec.put(out/f'{native}.candidate.json.gz',compressed),canonical_sha256=canonical,keys=len(result)))
            keys.extend((bucket,native,r['period_id'],r['source_id'],r['component_id']) for r in result)
            print(f'C132_NATIVE_DONE native={native} candidate_keys={len(result)}',flush=True)
        need(len(keys)==len(set(keys))==2568 and sha256(wire(sorted(keys))).hexdigest()==scope['ordered_keys_sha256']
             and len(openings)==8 and all(x['validated'] for x in openings),'EXACT_STANDALONE_CANDIDATE_KEYS')
        codec.put(out/'READY.json',wire(dict(status='C132_NATIVE_FIRST_CANDIDATE_ONLY_READY',pid=os.getpid(),
             candidate_keys=len(keys),fixed_reference_keys_distinct=162108,candidate_key_sha256=scope['ordered_keys_sha256'],
             checkpoint_body_reads=openings,files=files,real_source_reopens=0,effects=False)))
    except BaseException as error:
        try:
            codec.put(out/'FAILURE.json',wire(dict(reason=repr(error),pid=os.getpid(),owned_read_ledger=openings,
                                                   automatic_retry=False,effects=False)))
        except OSError as receipt_error:
            print('C132_FAILURE_RECEIPT_WRITE_FAILED',repr(receipt_error),file=sys.stderr,flush=True)
        raise


if __name__=='__main__':
    main()
