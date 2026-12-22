"""Read the new C127 products and reconstitute the ordered output keys and locator wire."""
from collections import Counter
from datetime import datetime
from fractions import Fraction
from hashlib import sha256,file_digest
from pathlib import Path
import gzip
import json
import math
import os
import sys

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
RUN=NUM/'C_技术265六日固定参考边界修复_v127/real_reference_v1'
PLAN=NUM/'C_技术265六日两桶校准入口准备_v125/readset.json'
CTL=NUM.parents[1]/'中控/新中控接手_2026-12-01'
RELEASE=CTL/'C127六日技术265两桶真实校准放行_v1.json'
PINS={}


def require(ok,why):
    if not ok:
        raise ValueError(why)


def wire(x):
    return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def digest(raw):
    return sha256(raw).hexdigest()


def register(p,expected=None,load=True):
    require(p.is_absolute() and p.resolve()==p and p not in PINS,'canonical once-only path')
    if load:
        raw=p.read_bytes()
        pin=dict(path=str(p),bytes=len(raw),sha256=digest(raw))
    else:
        raw=None
        with p.open('rb') as h:
            pin=dict(path=str(p),bytes=p.stat().st_size,sha256=file_digest(h,'sha256').hexdigest())
    require(expected in (None,pin,pin['sha256']),'linked member mismatch '+p.name)
    PINS[p]=pin
    return raw


def obj(p,expected=None):
    return json.loads(register(p,expected))


def results(blob):
    item=json.loads(gzip.decompress(blob))
    require(item['codec']=='C125_ORDERED_ATOM_RUNS_V1','exact codec version')
    atoms=item['atoms']
    require(all(isinstance(a,str) for a in atoms) and len(set(atoms))==len(atoms),'atom dictionary')
    for compact in item['rows']:
        expanded=[]
        for start,length in compact['dependency_locators']:
            require(type(start) is type(length) is int and length>0 and 0<=start<start+length<=len(atoms),
                    'ordered run bounds')
            for i in range(start,start+length):
                expanded.append(atoms[i])
        yield compact|{'dependency_locators':expanded}


def verify_checkpoints(h,bucket):
    ck=obj(h/'CHECKPOINTS.json')
    natives={x['native'] for x in bucket['targets']}
    require({x['native'] for x in ck}==natives and len(ck)==len(natives),'complete owned native checkpoints')
    for x in ck:
        base=h/'native_checkpoints'/str(x['native'])
        p=base/'window_manifest.json'
        m=obj(p,x['manifest'])
        require(m['parquet']==x['body'] and m['binding']['bucket']==bucket['bucket'] and
                m['binding']['inputs']==[g['pin'] for g in bucket['parts']] and
                [n['native'] for n in m['natives']]==[x['native']],'checkpoint binding')
        desc=dict(path=str(base/'window.parquet'),**x['body'])
        register(base/'window.parquet',desc,load=False)
    return len(ck)


def decode_and_verify(commit,h,expected,source,clocks,profile):
    native={r['native']:set(r['dates']) for r in expected['targets']}
    state=Counter()
    leaves=0
    keys=set()
    running=Counter()
    literal_checked=0
    numeric_types=Counter()
    for ref in commit['files']:
        p=Path(ref['path'])
        nid=int(p.name.split('.')[0])
        require(p==h/f'{nid}.native.json.gz' and nid in native and not running[nid],
                'native result path scope')
        payload={k:ref[k] for k in ('path','sha256','bytes')}
        values=results(register(p,payload))
        local=sha256()
        literal_path=h/f'{nid}.literal.json'
        literal=obj(literal_path) if literal_path.exists() else {}
        seen_lit=set()
        for r in values:
            local.update(wire(r)+b'\n')
            day,security,sid,component=(r[k] for k in ('period_id','security_id','source_id','component_id'))
            key=(day,security,sid,component)
            require(security==f'SHARADAR:{nid}' and r['native_security_id']==nid and day in native[nid]
                    and sid in source and component in source[sid]['components'] and key not in keys,'output identity')
            keys.add(key)
            s=source[sid]
            require((r['route_id'],r['source_version'],r['project_version'],r['parameters'])==
                    (s['route_id'],s['source_version'],s['project_version'],s['parameters']),'fixed source metadata')
            expected_kind=s.get('raw_kind',s.get('scalar_kinds'))
            expected_kind=expected_kind[component] if isinstance(expected_kind,dict) else expected_kind
            expected_kind='float64' if expected_kind=='float' else expected_kind
            require(r['scalar_kind']==expected_kind and r['status'] in ('SOURCE_NULL','HELD','FINITE')
                    and (r['raw'] is not None)==(r['status']=='FINITE'),'state/declared type')
            if r['raw'] is not None:
                require(type(r['raw']) is (float if expected_kind=='float64' else int)
                        and math.isfinite(r['raw']),'raw wire scalar type')
                numeric_types[expected_kind]+=1
            require(r['origin']=='REAL' and r['history_profile']==profile and
                    r['observation_endpoint']==day and r['signal_available_at']==clocks[day]['score_at'] and
                    r['qualification_asof_at']==clocks[day]['qualification_asof_at'] and
                    r['actual_available_at'] is r['actual_published_at'] is None and r['score'] is None,
                    'signal/lookahead/origin')
            latest=r['latest_input_available_at']
            require(latest is None or datetime.fromisoformat(latest)<=datetime.fromisoformat(r['signal_available_at']),
                    'no future dependency clock')
            seed=s.get('prefix_seed_date')
            if seed is not None:
                require(r['seed_identity']['seed_date']==seed,'seed provenance')
                if day<seed:
                    require(r['status']=='SOURCE_NULL' and r['reason_codes']==['BEFORE_REGISTERED_SEED'],
                            'structural preseed null')
            e=literal.get(day,{}).get(sid)
            if e is not None:
                source_raw=e['expected']
                expected_raw=(None if source_raw is None else
                              float(Fraction(int(source_raw[0],16),int(source_raw[1],16))))
                require(r['status']==e['state'] and (r['raw'] is None if expected_raw is None else
                        r['raw'] is not None and math.isclose(r['raw'],expected_raw,abs_tol=1e-12,rel_tol=1e-12)),
                        'pre-registered literal mismatch')
                seen_lit.add((day,sid))
            state[r['status']]+=1
            leaves+=len(r['dependency_locators'])
            running[nid]+=1
        require(local.hexdigest()==ref['canonical_sha256'] and running[nid]==ref['keys']==len(native[nid])*316,
                'canonical/daily native coverage')
        require(seen_lit=={(d,sid) for d,rows in literal.items() for sid in rows},'literal coverage')
        literal_checked+=len(seen_lit)
    require(set(running)==set(native) and len(keys)==expected['keys']==commit['keys'] and
            digest(wire(sorted(keys)))==expected['keys_sha256']==commit['keys_sha256'] and state==commit['states'],
            'full bucket keyset')
    return dict(keys=len(keys),states=state,ordered_leaf_occurrences=leaves,
                preregistered_literal_comparisons=literal_checked,finite_scalar_kinds=numeric_types,
                native_output_files=len(running))


def main():
    plan=obj(PLAN,'2f607ebe12412ed2e4240faf5228d61489003893026bb2daf4ea32fa0c8ad5d0')
    auth=obj(RELEASE,'c2f652299dc45725f7e31463de2f16319418fe7400afb4a807ec4ad332d1cb8b')
    ready=obj(RUN/'READY.json')
    require(ready['pid']==81201 and ready['keys']==auth['keys']==162108 and ready['source_reads']==0 and
            ready['native_first_rows']==0 and ready['effects'] is False and
            ready['peak_rss']<=plan['caps']['peak_rss_bytes'],'READY origin/bounds')
    clocks={x['observation_session']:x for x in plan['adopted_price_days']}
    source={s['source_id']:s for s in plan['sources']}
    totals=[]
    for ref,bucket in zip(ready['commits'],plan['expected_bucket_bounds'],strict=True):
        h=RUN/f"bucket_{bucket['bucket']}"
        require(Path(ref['path'])==h/'COMMIT.json','bound bucket commit path')
        commit=obj(h/'COMMIT.json',ref)
        require(commit['role']==ready['profile']==plan['profiles']['fixed'],'fixed profile')
        records=obj(h/'cache_ledger.json')
        require(records==commit['cache_objects'] and
                [(x['path'],x['bytes']) for x in records]==[(x['pin']['path'],x['pin']['bytes']) for x in bucket['parts']]
                and all(x['pin_verified'] and x['returned'] for x in records),'once-only verified cache reads')
        ck=verify_checkpoints(h,bucket)
        row=decode_and_verify(commit,h,bucket,source,clocks,ready['profile'])
        total_size=sum(f.stat().st_size for f in h.rglob('*') if f.is_file())
        require(total_size<=auth['caps']['output_bytes_per_bucket'],'bucket disk size')
        totals.append(dict(bucket=bucket['bucket'],checked=row,checkpoints=ck,cache_reads=records,bucket_bytes=total_size,
                           commit=ref))
    require(sum(b['checked']['keys'] for b in totals)==162108 and
            sum(len(x['cache_reads']) for x in totals)==22 and
            sum(r['bytes'] for b in totals for r in b['cache_reads'])==103990729,
            'full actual key/read census')
    require(len({r['path'] for b in totals for r in b['cache_reads']})==22,'repeated cache read')
    actual=sum(f.stat().st_size for f in RUN.rglob('*') if f.is_file())
    require(actual<=auth['caps']['combined_outputs_bytes'] and not list(RUN.rglob('*.pending')),'overall output/commit')
    require((HERE/'native.exit').read_text().strip()=='0','native exit')
    owned=sorted((p for path,p in PINS.items() if path.is_relative_to(RUN)),key=lambda p:p['path'])
    require({Path(x['path']) for x in owned}=={p for p in RUN.rglob('*') if p.is_file()},'all owned outputs bound')
    receipt=dict(status='C128_FIXED_REFERENCE_FULL_KEY_AND_WIRE_READBACK_PASS',
                 ready=PINS[RUN/'READY.json'],pid=os.getpid(),buckets=totals,keys=162108,
                 all_owned_output_files=owned,output_bytes=actual,peak_run_rss_bytes=ready['peak_rss'],
                 prepared_body_bytes=103990729,prepared_cache_reopens_by_verifier=0,
                 original_source_reopens=0,native_first_rows=0,effects=False)
    with (HERE/'readback_result.json').open('x') as h:
        json.dump(receipt,h,ensure_ascii=False,indent=2)
        h.write('\n')
    print(f'C128_READBACK_DONE pid={os.getpid()} keys=162108 native_checkpoints={sum(b["checkpoints"] for b in totals)}',flush=True)


if __name__=='__main__':
    main()
