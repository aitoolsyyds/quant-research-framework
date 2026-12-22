"""Complete D56 from 297 verified own cached footers and four pinned A45 footers."""
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import shutil
import struct
import types
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq

import run_footer_completion as d

A45=d.BASE/'A_REAL财报162共享输入_v45'
A45_SHA='e383da02b7d4f49a66aed6364599c37d21e7f09eb1f25a18407dcbb0defcae36'
CHECKPOINT_IO=[]

def read_owned_or_previous_footer(path,pin=None):
    actual=path.stat()
    raw=path.read_bytes()
    entry=dict(path=str(path),bytes=len(raw),sha256=d.sha(raw),mtime_ns=actual.st_mtime_ns)
    CHECKPOINT_IO.append(entry)
    if pin:
        d.need((len(raw),actual.st_mtime_ns)==(pin['bytes'],pin['mtime_ns'])
            and path.stat().st_mtime_ns==actual.st_mtime_ns,'old cached footer stat differs')
    return raw

def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    d.need(not (d.HERE/'recovery_execution.json').exists(),'keep original recovery attempt')
    d.need(shutil.disk_usage(d.HERE).free>=8*2**30+16*d.MB,'disk reserve')
    print(json.dumps(dict(stage='CACHE_ONLY_START',pid=os.getpid())),flush=True)
    prior=json.loads(d.control(d.HERE/'source_footer_execution.json'))
    result={}
    state='CACHE_RECOVERY_FAILED_RETAINED'
    try:
        m55=d.manifest(d.D55/'delivery_manifest.json',d.D55_SHA)
        def load(name):
            p=d.D55/name
            return json.loads(d.control(p,m55[str(p)]))
        next_=load('next_numeric_projection_plan.json')
        partial=load('run_v2/numeric_footer_readset.json')
        d.need(prior['status']=='FAILED_RETAINED' and prior['actual_footer_bytes']==25337148
               and len(prior['footer_ranges'])==298,'unexpected prior failure state')
        raw=d.control(A45/'delivery_manifest.json')
        d.need(d.sha(raw)==A45_SHA,'A45 cache manifest drift')
        historical={x['path']:x for x in json.loads(raw)['footer_cache_files']}
        codepath=d.D55/'plan_numeric_footers.py'
        protocol=types.ModuleType('d55_footer_math')
        protocol.__file__=str(codepath)
        exec(compile(d.control(codepath,m55[str(codepath)]),str(codepath),'exec'),protocol.__dict__)
        cur={d.identity(x):x for x in partial['files']}
        pending={d.identity(x):x for x in partial['pending_files']}
        todo={d.identity(x):x for x in next_['remaining_footer_ranges']}
        before={x['path']:x for x in prior['footer_ranges']}
        old_logs={x['path']:x for x in partial['footer_read_ranges'] if x['bytes']>8}
        g5=Path(prior['footer_ranges'][0]['path']).parents[2]
        copied=[]
        for k,row in cur.items():
            if k in todo:
                continue
            path=g5/row['source_pin']['path']
            protocol.stat_pin(path,row['source_pin'])
            p=old_logs[str(path)]
            d.need(p['offset']+p['bytes']+8==row['source_pin']['bytes'],'D55 prior metadata geometry')
            copied.append(dict(row,footer_reference=dict(origin='D55_SOURCE_FOOTER_READ_LEDGER_NO_CACHED_BODY',
                 offset_to_footer=p['offset'],footer_body_bytes=p['bytes'],file_size=row['source_pin']['bytes'])))
        d.need(len(copied)==49,'retained native D55 direct count')
        cache_path=d.HERE/'footer_metadata_cache.zip'
        supplemental_path=d.HERE/'a45_four_footer_pinned_cache.zip'
        with zipfile.ZipFile(io.BytesIO(read_owned_or_previous_footer(cache_path))) as local,              zipfile.ZipFile(supplemental_path,'x',compression=zipfile.ZIP_DEFLATED,compresslevel=5) as add:
            d.need(len(local.namelist())==len(pending)==297,'prior footer member count')
            for k,item in todo.items():
                part,kind=k
                old=cur.get(k) or pending[k]
                pin=item['pin']
                path=g5/pin['path']
                protocol.stat_pin(path,pin)
                cols=next_['role_columns'][kind]
                d.need(cols==old['columns'] and pin==old['source_pin'],'role/input mapping mismatch')
                name=f'{part}_{kind}.footer'
                ords=set(item['ordinals'])
                exact_body_len=item['read_bytes']
                if k in pending:
                    packed=local.read(name)
                    p=before[str(path)]
                    d.need(ords==set(old['pending_ordinals']) and
                        (p['offset'],p['bytes'],p['sha256'])==(item['offset'],exact_body_len,d.sha(packed[4:-8])),
                        'own checkpoint does not match exact real footer read')
                    cache_name=cache_path.name
                    origin='D56_PRIOR_SOURCE_FOOTER_CHECKPOINT'
                else:
                    d.need(ords==d.requested_ordinals(old),'old A45 ordinal proof differs')
                    hname=d.sha(str(path).encode())+'.bin'
                    cachepath=A45/'footer_cache'/hname
                    packed=read_owned_or_previous_footer(cachepath,historical[str(cachepath)])
                    if str(path) in before:
                        p=before[str(path)]
                        d.need(d.sha(packed[-p['bytes']:])==p['sha256'],
                               'failed original read does not match old identical footer tail')
                    add.writestr(name,packed)
                    cache_name=supplemental_path.name
                    origin='A45_ACCEPTED_FOOTER_CACHE_STAT_EXACT_GROUP_RECONCILIATION'
                d.need(packed[:4]==b'PAR1' and len(packed)==12+exact_body_len and
                       struct.unpack('<I4s',packed[-8:])==(exact_body_len,b'PAR1'),'footer length from footer body plus trailer')
                offset=pin['bytes']-8-exact_body_len
                parquet=pq.ParquetFile(pa.BufferReader(packed))
                if kind=='facts':
                    number=set(cols[7:37])
                    d.need(len(number)==30 and all(parquet.schema_arrow.field(f).type==pa.decimal256(76,18) for f in number),
                           'numeric field type drift')
                groups=protocol.physical_groups(parquet.metadata,ords,cols,offset)
                if k not in pending:
                    def core(g):
                        return g['row_group'],g['rows'],g['compressed_bytes'],g['uncompressed_bytes'],g['selected_ordinals']
                    d.need([core(g) for g in groups]==[core(g) for g in old['groups']],
                           'A45 cached data or current committed lineage disagrees with previously approved exact group totals')
                copied.append(dict(part_id=part,kind=kind,source_pin=pin,columns=cols,required_ordinal_count=len(ords),
                    group_proof=origin,groups=groups,footer_reference=dict(origin=origin,file=cache_name,
                    member=name,member_bytes=len(packed),sha256=d.sha(packed),offset_to_footer=offset,
                    footer_body_bytes=exact_body_len)))
                d.need(d.rss()<=1<<30,'RSS cap')
        identities={k:set() for k in ('facts','quality')}
        for row in copied:
            ords=d.requested_ordinals(row)
            role=row['kind']
            d.need(len(ords)==row['required_ordinal_count'] and not identities[role].intersection(ords),'duplicate locator')
            identities[role].update(ords)
        d.need(len(copied)==350 and identities['quality']==identities['facts'] and len(identities['facts'])==722,
               'incomplete ordinal alignment')
        per_role=d.footprint(copied,set(next_['role_columns']['facts'][7:37]))
        scoped=load('run_v2/reference_checkpoint.json')
        refs={name:m55[str(d.D55/'run_v2'/name)] for name in scoped['files']}
        d.need(all(refs[name]['sha256']==val for name,val in scoped['files'].items()),'scoped ref pins drift')
        total_cols=sum(role['compressed_bytes'] for role in per_role.values())
        result=dict(status='COMPLETE_EXACT_FACT_QUALITY_PROJECTION_PLAN_NO_VALUE_PAGE_READ',
            fact_quality_candidates=722,expected_numeric_quality_column_pages_bytes=total_cols,by_role=per_role,
            new_d56_source_footer_bytes=prior['actual_footer_bytes'],
            d55_d56_source_footer_bytes=partial['footer_actual_read_bytes']+prior['actual_footer_bytes'],
            retained_d55_direct_role_files=49,recovered_d56_own_footer_members=297,reused_a45_pinned_footers=4,
            a45_footer_binding='committed original stat, retained cache size and mtime, exact old group/column totals; one real overlapping range hash checked',
            real_numeric_quality_pages_read_bytes=0,real_key_and_reference_rereads=0,
            scope='physical ARY/ARQ candidate locator only; all 113 relatedticker claims unresolved',
            further_numeric_source_read='not authorized in D56')
        readset=dict(result,g5_root=str(g5),role_columns=next_['role_columns'],files=sorted(copied,key=d.identity),
            scoped_reference_inputs=refs,
            notes=dict(identity_entity='schema has native_security_id/key state and fiscal/report key context; D55 issuer/CIK and currency snapshot are not historical bridges',
               quality='sidecar parse enums and domain bitmasks on each field; join facts and quality by the physical ordinal',
               vintage='keep full ARY/ARQ vintage and prewarm; latest bad state cannot silently fall back; no MR/lastupdated substitution',
               public_clock='public_date is AR source filing day; actual intraday timestamp unknown. Link D55 approved calendar for named strictly-next-session research assumption.',
               notices='linked D55 potential notices require local scope and exact correction adjudication; no blanket clearance',
               next_run_io='numeric and quality rows filter by ordinal after each physical RG; charge exact selected chunks plus up to 4,125,642 B source metadata overhead for the 49 noncached D55 footers separately; existing D56/A45 caches avoid rereading the other 301 source footers'))
        d.write(d.HERE/'complete_numeric_readset.json',readset)
        state=result['status']
        print(json.dumps(result,ensure_ascii=False),flush=True)
    finally:
        spent=sum(x['bytes'] for x in d.CONTROL)
        d.need(prior['actual_control_bytes']+spent<=8*d.MB,'combined control cap')
        d.write(d.HERE/'recovery_execution.json',dict(status=state,pid=os.getpid(),
          finished_at=datetime.now(timezone.utc).isoformat(),actual_control_bytes=spent,actual_control=d.CONTROL,
          running_project_control_bytes_instrumented=prior['actual_control_bytes']+spent,
          cached_footer_input_bytes=sum(x['bytes'] for x in CHECKPOINT_IO),cached_footer_input_reads=CHECKPOINT_IO,
          newly_opened_underlying_source_files=0,new_source_bytes=0,
          rss_bytes=d.rss(),threads=[pa.cpu_count(),pa.io_thread_count()],result=result),indent=2)

if __name__=='__main__':
    main()
