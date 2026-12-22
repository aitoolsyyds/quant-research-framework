"""Freeze the exact accepted D107 control and 320 compressed baseline payload pins."""
import hashlib
import json
from pathlib import Path

from fiscal_codec import H,KEY,VERSION,PROJECTED,ROOTS,SCHEMAS,require,wire

B=H.parent
CTL=B.parents[1]/'中控/新中控接手_2026-12-01'
RELEASE=CTL/'D107财报共享依赖列式存储候选校准放行_v1.json'
RELEASE_SHA='d422b71d8ef177f47f186ecad7ae174c123014fd794d24d9e2df8a87484f6ef8'
D104=B/'D_财报162全历史计算与存储排程准备_v104'
SOURCES=(
 ('D95','D_财报28完整月池实际演算_v95','D95财报28完整月池中控限定验收_v1.json',28),
 ('D98','D_财报8年季混合内存预算恢复_v98','D98财报8完整月池修复复验中控限定验收_v2.json',8),
 ('D101','D_财报47完整月池实际演算_v101','D101财报47完整月池中控限定验收_v1.json',47),
 ('D103','D_财报75完整月池实际演算_v103','D103财报75完整月池中控限定验收_v2.json',75),
 ('D105','D_财报4统计完整月池实际演算_v105','D105财报4统计完整月池中控限定验收_v1.json',4),
)


def pin(p,raw):
    return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())


def body(p,expected=None):
    path=Path(p)
    require(path.resolve()==path,'D107_RESOLVED_PATH')
    raw=path.read_bytes()
    desc=pin(path,raw)
    require(expected is None or expected==desc,'D107_EXACT_FILE_PIN:'+path.name)
    return raw,desc


def control(p,expected=None):
    raw,desc=body(Path(p),expected)
    return json.loads(raw),desc


def write(p,obj):
    with p.open('xb') as f:
        f.write(wire(obj)+b'\n')


def manifest_link(root,ready):
    meta,_=control(ready['manifest']['path'],ready['manifest'])
    members=meta.get('own_members',meta.get('members'))
    return control(root/'linked_outputs.json',members['linked_outputs.json'])


def build():
    rc,rp=control(RELEASE)
    require(rp['sha256']==RELEASE_SHA and Path(rc['output_directory'])==H and rc['keys']==419580
           and rc['input_payload_bytes']==267750105 and rc['threads']==2
           and rc['output_cap_bytes']==2<<30 and rc['rss_cap_bytes']==4<<30
           and rc['disk_reserve_bytes']==8<<30,'D107_RELEASE_EXACT')
    meta,_=control(D104/'delivery_manifest.json',rc['design_manifest'])
    axis,ap=control(D104/'axis_partition_audit.json',meta['members']['axis_partition_audit.json'])
    month=next(x for x in axis['scope'] if x['period']=='202012')
    require(month['count']==2590,'D107_AXIS_COUNT')
    eligible={x['bucket']:x['natives'] for x in month['buckets']}
    buckets={i:[] for i in range(64)}
    accepted=[]
    for group,folder,receipt,source_count in SOURCES:
        acc,accept=control(CTL/receipt)
        require(acc['status'].startswith(('ACCEPTED_','PASS_')) and acc['keys']==source_count*2590
              and acc['sources']==source_count and not acc['effects'],'D107_ACCEPTED_ONLY')
        root=B/folder
        ready,rpin=control(root/'RESULT_READY.json')
        if group=='D98':
            a,_=control(acc['delivery_and709ledger']['path'],acc['delivery_and709ledger'])
            require(a.get('delivery_manifest',a.get('manifest'))==ready['manifest'] or
                    any(isinstance(v,dict) and v==ready['manifest'] for v in a.values()),'D107_D98_ACCEPTED')
        else:
            require(acc.get('producer_manifest',acc.get('manifest'))==ready['manifest'],'D107_ROOT_MANIFEST')
        links,lp=manifest_link(root,ready)
        by_name={Path(m['path']).name:m for m in links.values()}
        for j in buckets:
            p=by_name[f'bucket{j:02d}.commit.json']
            c,_=control(p['path'],p)
            payload=c['payload']
            require(c['origin']=='REAL' and c['bucket']==j and c['keys']==eligible[j]*source_count
                  and payload==by_name[f'bucket{j:02d}.jsonl.gz']
                  and Path(payload['path']).stat().st_size==payload['bytes'],'D107_ACCEPTED_PAYLOAD_STAT')
            buckets[j].append(dict(group=group,commit=p,input=payload,keys=c['keys'],keys_sha256=c['expected_keys_sha256']))
        accepted.append(dict(group=group,keys=acc['keys'],sources=source_count,
              receipt=accept,producer_ready=rpin,linked_index=lp))
    ordered=[dict(bucket=k,inputs=v,keys=sum(a['keys'] for a in v)) for k,v in buckets.items()]
    rows=[x for b in ordered for x in b['inputs']]
    require(len(rows)==len({x['input']['path'] for x in rows})==320 and sum(r['keys'] for r in rows)==419580
            and sum(r['input']['bytes'] for r in rows)==267750105,'D107_EXACT_TOTAL_SCOPE')
    write(H/'input_plan.json',dict(release=rp,authority=rc,accepted=accepted,axis=ap,
              buckets=ordered,keys=419580,input_files=320,input_bytes=267750105))
    write(H/'schema.json',dict(version=VERSION,partition='bucket=00..63',key=list(KEY),projected=list(PROJECTED),
          presence_bit_order=list(PROJECTED),root_paths=[dict(column=n,path=list(p)) for n,p in ROOTS],
          tables={k:[dict(name=f.name,type=str(f.type),nullable=f.nullable) for f in s] for k,s in SCHEMAS.items()},
          table_ids='zero-based physical row positions local to one package; order must be preserved',
          encoding='UTF-8 JSON for structured residuals or atoms, type-preserving canonical sorted keys',
          key_digest='security_id,source_id,period_id,component_id joined by tab + newline, sorted per commit',
          hash='sha256 of canonical UTF-8 JSON rows + LF in row order; keys sorted inside objects; arrays untouched',
          compression='Parquet ZSTD, 2048 rows per row group'))
    print('D107_INPUT_METADATA',len(rows),sum(r['keys'] for r in rows),sum(r['input']['bytes'] for r in rows))

if __name__=='__main__':
    build()
