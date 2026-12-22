"""Validate D78 against frozen D74/D76 and record exact producer inputs without opening source."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import shutil

H=Path(__file__).resolve().parent
BASE=H.parent
CTL=BASE.parents[1]/'中控/新中控接手_2026-12-01'
D74=BASE/'D_其余63桶价量共享缓存准备_v74'
D76=BASE/'D_余62桶批次与历史节点接入_v76'
EXCLUDED={0,8,35,44}
KNOWN={'D74':'720f33dca171cbe16ec2f897dab9f4fe2b71400ba5c878dd4884ad5a40cd07dc',
       'plan':'111b4fd18f5ef677801f89cdfb62145d914f58a069ecd826e26e2de3a28eb848',
       'release_index':'ea32cb6e490df0f06cf3abea6921ad08c942e1efe13b96829d9c6bf3a6624e86',
       'D76':'ef637d1968015a6d0533f487e92e4426ddb6d3ad26ce6e54e6356a550ab61372'}
INDEX=CTL/'D78余60桶精确输入放行_v1/release_index.json'


def read(path,pin=None):
    f=path.read_bytes()
    d=dict(path=str(path),bytes=len(f),sha256=sha256(f).hexdigest())
    if pin:
        assert all(pin[k]==d[k] for k in d if k in pin),path
    return f,d


def load(path,sha=None):
    b,p=read(path,None if not sha else {'sha256':sha})
    return json.loads(b),p


def stat(path):
    s=path.stat()
    return [s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns]


def write(path,result):
    with path.open('x') as f:
        json.dump(result,f,ensure_ascii=False,indent=2)
        f.write('\n')


def main():
    cli=argparse.ArgumentParser()
    cli.add_argument('--out',type=Path,required=True)
    cli.add_argument('--effective-root-index',action='store_true')
    a=cli.parse_args()
    assert a.out.resolve().parent==H and not a.out.exists()
    d74,mp=load(D74/'delivery_manifest.json',KNOWN['D74'])
    for pin in d74['members'].values(): read(Path(pin['path']),pin)
    plan,pp=load(D74/'market_plan.json',KNOWN['plan'])
    d76,p76=load(D76/'delivery_manifest.json',KNOWN['D76'])
    plan76=json.loads(read(D76/'market_62_schedule.json',d76['members']['market_62_schedule.json'])[0])
    original_index,original_pin=load(INDEX,KNOWN['release_index'])
    directory=INDEX.parent
    raw_index,ip=original_index,original_pin
    if a.effective_root_index:
        directory=CTL
        raw_index,ip=load(CTL/'D78余60桶根目录收据索引_v2.json','1126aa559025b1a0f04f308870976e8a21c6071154c354307bb9c7a9c022a977')
        assert raw_index['supersedes_index_path']==str(INDEX)
        assert [{k:v for k,v in r.items() if k!='path'} for r in raw_index['buckets']]==[{k:v for k,v in r.items() if k!='path'} for r in original_index['buckets']]
    assert raw_index['status']=='EXACT60_INPUT_PROJECTIONS_RELEASED_MAX2_WORKERS'
    assert raw_index['concurrent_max']==2 and raw_index['factor_or_effect_authorized'] is False
    assert raw_index['producer_manifest_sha256']==mp['sha256'] and raw_index['market_plan_sha256']==pp['sha256']
    indexed={e['bucket']:e for e in raw_index['buckets']}
    assert len(raw_index['buckets'])==len(indexed)==60 and set(indexed)==set(range(64))-EXCLUDED
    waves=[w['buckets'] for w in plan76['waves'] if w['wave']!=1]
    assert len(waves)==30 and {k for b in waves for k in b}==set(indexed)
    rows={}
    for bucket,e in indexed.items():
        src=plan['buckets'][str(bucket)]
        r=Path(e['path'])
        assert r.parent==directory and r.resolve()==r
        b,p=read(r,e); token=json.loads(b)
        proposal=plan76['bucket_schedules'][str(bucket)]['release_proposed_fields']
        assert all(token[k]==v for k,v in proposal.items())
        assert (e['source_body'],e['source_footer'])==(src['body_bytes'],src['footer_bytes'])
        assert stat(Path(src['path']))==src['source_stat']
        out=D74/src['output_child']
        assert not out.exists() and not out.is_symlink(),('EXISTING_SOURCE_ATTEMPT',out)
        rows[bucket]=dict(bucket=bucket,release=p,cache_dir=str(out),source=src,
            freeze_path_compatible=(r.parent==CTL))
    body=sum(k['source']['body_bytes'] for k in rows.values())
    footer=sum(k['source']['footer_bytes'] for k in rows.values())
    assert (body,footer)==(raw_index['source_body_total'],raw_index['source_footer_total'])==(1452639076,1313538)
    hard=raw_index['aggregate_output_hard_max']
    free=shutil.disk_usage(H).free
    assert hard==60*plan['resource_caps']['output_bytes'] and free>=hard+raw_index['disk_reserve']
    holds=[r['bucket'] for r in rows.values() if not r['freeze_path_compatible']]
    result=dict(status='BLOCKED_D74_EXACT_CONTROLLER_PATH' if holds else 'EXACT_SOURCE_PREFLIGHT_READY',
        index=ip,original_nested_index=original_pin,D74=mp,plan=pp,D76=p76,buckets=rows,waves=waves,raw_plan_body_bytes=body,
        raw_plan_footers_bytes=footer,max_live=2,free_bytes=free,aggregate_output_cap=hard,
        reserve_bytes=raw_index['disk_reserve'],path_hold_buckets=holds,producing_native_pids=[],
        source_body_or_footer_open_count=0,formula_or_effect_calls=0)
    write(a.out,result)
    print(result['status'],len(rows),'first_wave',waves[0],'path_holds',len(holds),flush=True)


if __name__=='__main__':
    main()
