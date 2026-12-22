"""Complete the 301 released fact/quality footer ranges; never read data pages."""
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import struct
import types
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq

HERE=Path(__file__).resolve().parent
BASE=HERE.parent
D55=BASE/'D_财报四锚点真实键恢复_v55'
D52=BASE/'D_财报四锚点供给读集_v52'
RELEASE=BASE.parent.parent/'中控/新中控接手_2026-12-01/D56财报事实质量页脚补齐放行_v1.json'
D55_SHA='7fa6d69c0540e5be5bad2e9efc5a905a33d55a7819f64933bfda79ee70b5ba23'
D52_SHA='9b61f0b5c4aa066355400c3f9e9703fb99ce522806d38bb372c0fe584a3464cf'
MB=1<<20
CONTROL=[]
FOOTERS=[]

def need(condition,message):
    if not condition:
        raise ValueError(message)

def sha(data):
    return hashlib.sha256(data).hexdigest()

def write(path,value,*,indent=None):
    tmp=path.with_suffix('.tmp')
    tmp.write_text(json.dumps(value,ensure_ascii=False,indent=indent,
        separators=None if indent else (',',':'))+'\n')
    tmp.replace(path)

def control(path,pin=None):
    length=path.stat().st_size
    need(sum(i['bytes'] for i in CONTROL)+length<=8*MB,'control cap before read')
    data=path.read_bytes()
    entry=dict(path=str(path),bytes=len(data),sha256=sha(data))
    CONTROL.append(entry)
    if pin is not None:
        need((len(data),entry['sha256'])==(pin['bytes'],pin['sha256']),f'control changed {path}')
    return data

def manifest(path,expected):
    raw=control(path)
    need(sha(raw)==expected,f'manifest changed {path}')
    return {str((path.parent/r['path']).resolve()):r for r in json.loads(raw)['files']}

def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

def identity(x):
    return x['part_id'],x['kind']

def requested_ordinals(e):
    return {int(q) for g in e['groups'] for q in g['selected_ordinals']}

def range_only(path,item,protocol,base_bytes,release):
    n=item['read_bytes']
    at=item['offset']
    pin=item['pin']
    h=item['footer_length']
    protocol.stat_pin(path,pin)
    need(at==pin['bytes']-8-h and h>0 and at>=4,'footer range offset')
    need(base_bytes+sum(r['bytes'] for r in FOOTERS)+n<=release['cumulative_footer_cap'],'cumulative footer cap')
    with path.open('rb',buffering=0) as raw:
        raw.seek(at)
        data=raw.read(n)
    FOOTERS.append(dict(path=str(path),offset=at,bytes=len(data),sha256=sha(data),action=item['action']))
    protocol.stat_pin(path,pin)
    need(len(data)==n,'short exact footer range')
    if item['action']=='READ_FOOTER_BODY_ONLY_ALREADY_VERIFIED_TRAILER':
        need(n==h,'body only length differs')
        packed=b'PAR1'+data+struct.pack('<I4s',h,b'PAR1')
    else:
        need(item['action']=='READ_FOOTER_WITH_TRAILER_TO_ADD_COLUMN_SPANS' and n==h+8
             and struct.unpack('<I4s',data[-8:])==(h,b'PAR1'),'trailer mismatch')
        packed=b'PAR1'+data
    return packed

def footprint(bindings,numeric_fields):
    totals={}
    for kind in ('facts','quality'):
        entries=[r for r in bindings if r['kind']==kind]
        role=Counter()
        for entry in entries:
            seen=set()
            for g in entry['groups']:
                role.update(physical_rows=g['rows'],row_groups=1)
                for c,(offset,n,u) in zip(entry['columns'],g['spans_by_column'],strict=True):
                    need((offset,n) not in seen,'duplicate chunk range in same role file')
                    seen.add((offset,n))
                    field=c.removeprefix('domain__')
                    lane='numeric_and_numeric_quality' if field in numeric_fields else 'control_and_control_quality'
                    role.update(chunk_ranges=1,compressed_bytes=n,uncompressed_bytes=u,**{lane+'_compressed_bytes':n})
            ordered=sorted(seen)
            need(all(a+n<=b for (a,n),(b,_) in zip(ordered,ordered[1:])),'overlapping selected chunk ranges')
        totals[kind]=dict(role)|{'unique_files':len(entries)}
    return totals

def main():
    need(not (HERE/'started.json').exists(),'D56 only once, retain original run')
    need(shutil.disk_usage(HERE).free>=8*2**30+16*MB,'disk reserve before')
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    at=datetime.now(timezone.utc).isoformat()
    write(HERE/'started.json',dict(pid=os.getpid(),started_at=at))
    stat='FAILED_RETAINED'
    result={}
    print(json.dumps({'stage':'START','pid':os.getpid()}),flush=True)
    try:
        m55=manifest(D55/'delivery_manifest.json',D55_SHA)
        m52=manifest(D52/'delivery_manifest.json',D52_SHA)
        release=json.loads(control(RELEASE))
        need(release['status']=='D56_FOOTER_ONLY_RELEASED' and release['D55_manifest']==D55_SHA
            and release['financial_numeric_quality_pages_authorized'] is False,'release scope')
        def bound(path,ds):
            return control(path,ds[str(path)])
        next_=json.loads(bound(D55/'next_numeric_projection_plan.json',m55))
        partial=json.loads(bound(D55/'run_v2/numeric_footer_readset.json',m55))
        keymeta=json.loads(bound(D52/'key_plan.json',m52))
        fields=json.loads(bound(D52/'field_map.json',m52))
        protocol=types.ModuleType('d55_footer_math')
        codepath=D55/'plan_numeric_footers.py'
        protocol.__file__=str(codepath)
        exec(compile(bound(codepath,m55),str(codepath),'exec'),protocol.__dict__)
        pending={identity(r):r for r in partial['pending_files']}
        resolved={identity(r):r for r in partial['files']}
        todo={identity(r):r for r in next_['remaining_footer_ranges']}
        reuse={k for k,r in resolved.items() if r['group_proof']=='ACCEPTED_A45_ORDINAL_AND_COLUMN_METADATA_BINDING'}
        cached=(resolved.keys()-reuse)
        need(todo.keys()==pending.keys()|reuse and len(todo)==301 and len(cached)==49,'released role count')
        base_bytes=partial['footer_actual_read_bytes']
        old_ranges={(r['path'],r['offset'],r['bytes']) for r in partial['footer_read_ranges']}
        need(sum(r['read_bytes'] for r in todo.values())==release['new_footer_bytes']==25590838
             and base_bytes+release['new_footer_bytes']==release['expected_cumulative_footer_bytes']==29716480,
             'released footer byte totals')
        g5=Path(keymeta['g5_root'])
        role_cols=next_['role_columns']
        committed={p['part_id']:p['fact_quality_candidates'] for p in keymeta['parts']}
        # No key-body input. Every old locator is carried by the two independently
        # assembled, frozen role readsets. Compare their complete ordinal universes.
        resulting=[]
        for k in sorted(cached):
            old=resolved[k]
            path=g5/old['source_pin']['path']
            protocol.stat_pin(path,old['source_pin'])
            z=[(at,n) for p,at,n in old_ranges if p==str(path) and n>8]
            need(len(z)==1 and z[0][0]+z[0][1]+8==old['source_pin']['bytes'],'D55 prior footer range')
            resulting.append(dict(old,footer_reference=dict(origin='D55_SOURCE_FOOTER_READ_LEDGER_NO_CACHED_BODY',
                offset_to_footer=z[0][0],footer_body_bytes=z[0][1],file_size=old['source_pin']['bytes'])))
        cache_path=HERE/'footer_metadata_cache.zip'
        with zipfile.ZipFile(cache_path,'x',compression=zipfile.ZIP_DEFLATED,compresslevel=5) as cache:
            for i,(k,item) in enumerate(todo.items(),1):
                part,kind=k
                old=resolved.get(k) or pending[k]
                pin=item['pin']
                cols=role_cols[kind]
                need(pin==old['source_pin']==committed[part][kind] and cols==old['columns'],'source role binding')
                h=item['footer_length']
                path=g5/pin['path']
                ordinals=set(item['ordinals'])
                if k in pending:
                    need(ordinals==set(old['pending_ordinals']) and item['read_bytes']==old['footer_metadata_bytes_remaining']
                        and (str(path),pin['bytes']-8,8) in old_ranges,'missing prior validated trailer')
                else:
                    need(k in reuse and ordinals==requested_ordinals(old),'A45 ordinal binding')
                packed=range_only(path,item,protocol,base_bytes,release)
                parquet=pq.ParquetFile(pa.BufferReader(packed))
                if kind=='facts':
                    schema=parquet.schema_arrow
                    need(all(schema.field(field).type==pa.decimal256(76,18) for field in fields['numeric_fields_union']),
                         'numeric data type drift')
                groups=protocol.physical_groups(parquet.metadata,ordinals,cols,item['offset'])
                if k in reuse:
                    summary=lambda g:(g['row_group'],g['rows'],g['compressed_bytes'],g['uncompressed_bytes'],
                                       tuple(g['selected_ordinals']))
                    need([summary(g) for g in groups]==[summary(g) for g in old['groups']],'old A45 exact totals changed')
                name=f'{part}_{kind}.footer'
                cache.writestr(name,packed)
                resulting.append(dict(part_id=part,kind=kind,source_pin=pin,columns=cols,
                    required_ordinal_count=len(ordinals),group_proof='D56_DIRECT_ROLE_FOOTER_ORDINAL_STATISTICS',
                    groups=groups,footer_reference=dict(origin='D56_OWNED_FOOTER_CACHE',file=cache_path.name,
                    member=name,member_bytes=len(packed),sha256=sha(packed),offset_to_footer=item['offset'],footer_body_bytes=h)))
                need(rss()<=release['RSS'] and cache_path.stat().st_size<release['output']-5*MB,'cache/RSS cap')
                if i%100==0:
                    print(json.dumps({'stage':'FOOTER_PROGRESS','completed':i,
                                      'bytes':sum(r['bytes'] for r in FOOTERS)}),flush=True)
        by_role={k:set() for k in ('facts','quality')}
        for x in resulting:
            ords=requested_ordinals(x)
            need(len(ords)==x['required_ordinal_count'] and not by_role[x['kind']].intersection(ords),'locator duplication/omission')
            by_role[x['kind']].update(ords)
        need(len(resulting)==350 and by_role['facts']==by_role['quality']
             and len(by_role['facts'])==next_['known_ordinal_count']==722,'complete cross-role ordinals')
        nbytes=sum(x['bytes'] for x in FOOTERS)
        need(nbytes==release['new_footer_bytes'] and len(FOOTERS)==301,'complete exact bytes')
        required_roles=footprint(resulting,set(fields['numeric_fields_union']))
        side_controls=json.loads(bound(D55/'run_v2/reference_checkpoint.json',m55))
        ref_pins={name:m55[str(D55/'run_v2'/name)] for name in
                  ('identity_route_evidence.json','ticker_routes.json','notice_candidates.json','XNAS_alias_schedule_1971_2026.csv.gz')}
        need(all(ref_pins[name]['sha256']==sha_value for name,sha_value in side_controls['files'].items()),'side pin mismatch')
        expected_pages=sum(d['compressed_bytes'] for d in required_roles.values())
        result=dict(status='COMPLETE_EXACT_FACT_QUALITY_PROJECTION_PLAN_NO_VALUE_PAGE_READ',
                    fact_quality_candidates=len(by_role['facts']),dimension_policy='722 D55 candidate ARY/ARQ vintages retained',
                    official_source_pages_bytes=expected_pages,by_role=required_roles,
                    new_footer_bytes=nbytes,cumulative_footer_bytes=base_bytes+nbytes,
                    native_binding='PARTIAL_TICKER_CANDIDATES_ONLY_ALL14',
                    reference_status='D55_SCOPED_REFERENCE_PINS_LINKED_NOT_REOPENED',
                    real_numeric_quality_pages_read_bytes=0,real_key_and_reference_rereads=0)
        write(HERE/'complete_numeric_readset.json',dict(result,g5_root=str(g5),role_columns=role_cols,
            files=sorted(resulting,key=identity),origin_notes=dict(physical_fields='30 decimal facts, control fields and corresponding field quality',
               identity='native_security_id/key state and row context from G5; current-only CIK/currency from linked filtered reference',
               actual_publication='unknown; public_date is filing day; strict-next-session close is research-clock assumption',
               field_quality='quality sidecar parse enum plus domain mask, independent ordinal joins, preserve tombstones',
               notices='scope and possible named correction adjudicated separately; no automatic clearance',
               prohibited='no MR, ticker-only bridge, rounding, rescaling, add FX or broad missing fill'),
            scoped_reference_inputs=ref_pins))
        stat=result['status']
        need(shutil.disk_usage(HERE).free>=8*2**30,'disk reserve after output')
        print(json.dumps(result,ensure_ascii=False),flush=True)
    finally:
        write(HERE/'source_footer_execution.json',dict(status=stat,pid=os.getpid(),started_at=at,
            finished_at=datetime.now(timezone.utc).isoformat(),actual_control_bytes=sum(x['bytes'] for x in CONTROL),
            actual_footer_bytes=sum(x['bytes'] for x in FOOTERS),rss_bytes=rss(),
            threads=[pa.cpu_count(),pa.io_thread_count()],control_reads=CONTROL,footer_ranges=FOOTERS,result=result),
            indent=2)

if __name__=='__main__':
    main()
