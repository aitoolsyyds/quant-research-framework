"""One exact D62 bucket projection. No factor calls."""
import argparse
from bisect import bisect_left
from collections import Counter, defaultdict
import csv
from datetime import date, datetime
import gzip
from hashlib import sha256
import io
import json
import math
import os
from pathlib import Path
import resource
import shutil
import sys
import time
import traceback
from types import ModuleType
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
P=H.parent
CTL=P.parents[1]/'中控/新中控接手_2026-12-01'
A66=P/'A_正式月度61网格与列式原型_v66'
A68=P/'A_MONTH61校准输入物化_v68'
A69=P/'A_MONTH61共享计算与恢复_v69'
A71=P/'A_月度61无损存储校准_v71'
A72=P/'A_MONTH61物理编码优化_v72'
D62=P/'D_剩余39真实供给与共享读集_v62'
B52=P/'B_正式供给采用与参考准备_v52'
G2=P.parent/'阶段5顺序数据验收/G2_既有行情注册适配_v1'
AUTH=CTL/'A73首桶共享输入与生产薄接入准备放行_v1.json'
AUTH_SHA='61c2f9a33b5dfc7944b57e791dcf6ccbe88816e49c25cab5bf436aab611476d9'
OPEN_RECEIPT=CTL/'B55_2真实开盘价窄表独立中控验收_v1.json'
OPEN_SHA='27ce76f04a344267af3eb2e33dcb2af15797f3b00c52161da70dd5133014069d'
PINS={
 A66:'ea8acad0e6ca15c2c8b1875cc475408ab9f04a1b45f2241a1be70dae57d05b28',
 A68:'7479dc9027569d80b5a0a70dd3e219869d06f5006d1ca7dcd37604086cd89f55',
 A69:'74ddbbdea59d518a5811c78da61ea472ea1bda4d9a98cb32b7804fea864d73c9',
 A71:'1067f5c992ab73e9ada96838f188d56bae3d88b4bfe391d17c213183d9ee672a',
 A72:'aa753d01b73d96c6e78e0fe244b30c2450e502030dccdaa5464b7dec561a5cfd',
 D62:'48974149b3394c8a7300c8c8a97d72c3ea29ce9f33f851acf16bbb6b1d331bed',
 B52:'ecfedd50a13b245d738bc8b5cfd0b5239a1ce94bca25f8660c7ef3ec57b9b5cc',
}
DESC='4672ac12721d4ec08c5e04e5870fd3b1472fb27685adbbcd0c389ed114257674'
LEGACY='af4afce82773ddd106e4a821c215342ef8d65b713de5b70cad4bf2d69920c633'
SOURCE=P.parent/'B_数据适配/full_daily_v1/store/bucket_08.parquet'
SOURCE_STAT=(16777232,35378967,31105857,1796085833229836883)
SOURCE_BODY=27683439
MIB=2**20
CAP=dict(control=64*MIB,body=28*MIB,footer=MIB,references=301548,encoded_plus_arrow=256*MIB,
        rss=1024*MIB,output=256*MIB,disk=8192*MIB,threads=2)
START=date(1997,12,31)
END=date(2025,12,31)
STALL=H/'bucket08_input_v1'
QUAL_SHA='6f5a2483e235ad46cf80c3ebe983491adcedb0ef541beac56355cdc1633d1cb6'
OPEN_MASK=897


def need(b,why):
    if not b:
        raise ValueError(why)


def canonical(x):
    return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def sha(b):
    return sha256(b).hexdigest()


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def stat(p):
    s=p.stat()
    return s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns


def sync(p):
    fd=os.open(p,os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def pin(p,b=None):
    if b is None:
        b=p.read_bytes()
    return dict(path=str(p),bytes=len(b),sha256=sha(b))


def space():
    used=sum(p.stat().st_size for p in H.rglob('*') if p.is_file())
    need(rss()<CAP['rss'] and used<CAP['output'] and shutil.disk_usage(H).free>=CAP['disk'],'OUTPUT_RSS_OR_DISK_CAP')
    return CAP['output']-used


def persist(p,b):
    need(len(b)+4096<=space(),'A73_OUTPUT_CAP')
    with p.open('xb') as f:
        f.write(b)
        f.flush()
        os.fsync(f.fileno())
    sync(p.parent)


def save(p,x):
    persist(p,canonical(x)+b'\n')


def module(name,path,body):
    m=ModuleType(name)
    m.__file__=str(path)
    sys.modules[name]=m
    exec(compile(body,str(path),'exec'),vars(m))
    return m


class Inputs:
    """Small explicit controls and public objects. Supports the frozen A69 bootstrap."""
    def __init__(self):
        self.plans={}
        self.seen={}
        self.ledger=[]
        self.count=Counter()
        self.manifests={}

    def register(self,paths,role='control'):
        for p,v in paths.items():
            p=Path(p)
            expected=v if isinstance(v,str) else v['sha256']
            size=None if isinstance(v,str) else v['bytes']
            if p in self.plans:
                before,earlier,previous_role=self.plans[p]
                need(before==expected and previous_role==role and (earlier is None or size is None or earlier==size),
                      'CONTROL_PIN_OR_PURPOSE_DRIFT:'+str(p))
            else:
                self.plans[p]=(expected,size,role)

    def read(self,p,expected=None,role='control'):
        p=Path(p)
        if expected is not None:
            self.register({p:expected},role)
        target,size,kind=self.plans[p]
        if p in self.seen:
            return self.seen[p]
        before=stat(p)
        need(p==p.resolve() and (size is None or before[2]==size) and self.count[kind]+before[2]<=CAP[kind],
             'EXPLICIT_FILE_AND_BUDGET:'+str(p))
        row=dict(path=str(p),category=kind,opens=0,bytes=0,identity_before=list(before))
        self.ledger.append(row)
        with p.open('rb',buffering=0) as f:
            row['opens']=1
            b=f.read(before[2]+1)
        self.count[kind]+=len(b)
        row.update(bytes=len(b),sha256=sha(b),identity_after=list(stat(p)))
        need(row['bytes']==before[2] and row['sha256']==target and tuple(row['identity_after'])==before,'FILE_PIN_OR_STAT_DRIFT:'+str(p))
        self.seen[p]=b
        return b

    def json(self,p,expected=None,role='control'):
        return json.loads(self.read(p,expected,role))

    def mapping(self,root):
        if root not in self.manifests:
            m=self.json(root/'delivery_manifest.json',PINS[root])
            vals=m.get('files',m.get('members'))
            self.manifests[root]=vals if isinstance(vals,dict) else {v['relative_path']:v for v in vals}
        return self.manifests[root]

    def member(self,root,rel,role='control'):
        return self.read(root/rel,self.mapping(root)[rel],role)

    def import_member(self,name,root,relative):
        return module(name,root/relative,self.member(root,relative))


def frozen_context(rx):
    release=rx.json(AUTH,AUTH_SHA)
    need(release['firstyearfactor_scope']['factor_execution_released'] is False and release['planned_body_bytes']==SOURCE_BODY
         and release['public_refs']==CAP['references'] and release['status']=='A73_SHARED_BUCKET08_INPUT_PREPARATION_AND_PUBLIC_THIN_RUNNER_RELEASED',
         'A73_RELEASE_SCOPE')
    open_accept=rx.json(OPEN_RECEIPT,OPEN_SHA)
    need(open_accept['status']=='ACCEPTED_EXACT_REAL_OPEN_INPUT_PROJECTION_NOT_PRICE_FACTORS','OPEN_ROLE_ACCEPTANCE')
    c=rx.import_member('_a73_io',A66,'local_io.py')
    p=rx.import_member('_a73_projection',A68,'projection_domain.py')
    raw_module=module('_a73_g2',G2/'legacy_stocks.py',rx.read(G2/'legacy_stocks.py',LEGACY))
    descriptor=rx.json(G2/'source_descriptor.json',DESC)
    g2=object.__new__(raw_module.LegacyStocks)
    g2.spec=descriptor
    schema=pa.schema([*p.SCHEMA,('open',pa.float64()),('open_purpose_quality_ready',pa.bool_()),('open_domain_ready',pa.bool_())])
    return release,c,p,g2,descriptor,schema


def scope(rx):
    plan=json.loads(rx.member(D62,'run/shared_quote_readset.json'))
    part=next(r for r in plan['physical_parts'] if r['pin']['bucket']==8)
    cols=tuple(plan['columns'])
    need(len(cols)==14 and cols[-1]=='open' and len(set(cols))==14 and len(part['groups'])==13
         and part['pin']['path']==str(SOURCE) and part['pin']['bytes']==SOURCE_STAT[2] and
         part['source_identity']['before_after_stat']==list(SOURCE_STAT),'EXACT_D62_SOURCE_AND_AXES')
    total=0
    for g in part['groups']:
        need(set(g['chunks'])==set(cols),'EXACT_14_COLUMNS_PER_D62_GROUP')
        total+=sum(hi-lo for lo,hi,_ in g['chunks'].values())
    need(total==SOURCE_BODY,'EXACT_D62_COMPRESSED_BYTES')
    with np.load(io.BytesIO(rx.member(A66,'eligibility_axes.npz')),allow_pickle=False) as f:
        ids=f['ids']; months=f['periods']
        positions=np.flatnonzero(ids%64==8)
        flags=np.unpackbits(f['next_session_eligible'],axis=1,count=len(ids),bitorder='little')[:,positions].astype(bool)
        selected=ids[positions].tolist()
        ever=ids[positions[np.flatnonzero(flags.any(axis=0))]].tolist()
        month_axis=months.tolist()
    need(len(selected)==len(set(selected))==354 and len(ever)==106 and len(month_axis)==192,'CANDIDATE_VS_NASDAQ_AXES')
    first=json.loads(rx.member(A72,'first_bucketyear_thinrunner_plan.json'))
    need(first['exact_scope']['canonical_keys_sha256']==QUAL_SHA and first['exact_scope']['keys']==36844,'FIRST_C79_AXIS')
    for i,m in enumerate(month_axis[:12]):
        calculated=[n for n,on in zip(selected,flags[i],strict=True) if on]
        need(calculated==first['exact_scope']['membership'][m],'FIRST_YEAR_A66_C79_MEMBERSHIP_MISMATCH')
    return part,cols,selected,ever,month_axis,flags,first


def schema_for_source(p,s,cols):
    need(tuple(cols)==(*p.COLUMNS,'open') and s.field('open').type==pa.float64(),'OPEN_PHYSICAL_ARROW_DOUBLE_REQUIRED')
    result=p.validate_schema(s,False)
    return dict(result,open=str(s.field('open').type))


def convert(p,g2,desc,schema,raw,positions,rg,start):
    base,digest=p.normalize(raw,positions,g2,desc['source'],rg,start,None)
    open_=raw['open']
    mask=raw['field_issue_mask']
    q=g2.purpose_field_quality(raw,['open'])
    direct=pc.equal(pc.bit_wise_and(mask,pa.scalar(OPEN_MASK,pa.uint16())),0)
    need(q.equals(direct),'OPEN_B55_QUALITY_BITS')
    d=pc.and_kleene(pc.is_finite(open_),pc.greater(open_,0))
    out=pa.Table.from_arrays([*base.columns,open_,q,d],schema=schema)
    need(p.exact_hash(out,(*p.PRICES,'open'))==p.exact_hash(raw,(*p.PRICES,'open')),'RAW_7_PRICE_AND_VOLUME_BITS')
    return out


def reference_copy(rx,output):
    pins={k:v for k,v in rx.mapping(B52).items() if k.startswith('public_reference_buffers/')}
    name='XNAS_alias_schedule_1971_2026.csv.gz'
    evidence={}
    buffers={}
    out=output/'public_references'
    out.mkdir()
    for rel,row in pins.items():
        b=rx.member(B52,rel,'references')
        f=Path(rel).name
        persist(out/f,b)
        buffers[f]=b
        evidence[f]=pin(out/f,b)
    need(len(evidence)==3 and rx.count['references']==301548,'EXACT_PUBLIC_REFERENCE_BUFFERS')
    with gzip.open(io.BytesIO(buffers[name]),'rt',encoding='utf-8',newline='') as inp:
        timeline=[(r['session_date'],datetime.fromisoformat(r['close'])) for r in csv.DictReader(inp)]
    days=[d for d,t in timeline]
    need(days==sorted(set(days)) and all(t.tzinfo is not None for _,t in timeline),'XNAS_REFERENCE_ORDER_AND_AWARE')
    calendar={date.fromisoformat(d):t for (d,_),(_,t) in zip(timeline,timeline[1:]) if START.isoformat()<=d<=END.isoformat()}
    need(len(calendar)<=7400 and date(2025,12,31) in calendar,'PER_NATIVE_7400_CALENDAR_AXIS')
    return evidence,calendar


def range_check(c,meter,part,cols):
    md,footer=c.parquet_footer(meter)
    frozen=part['source_identity']['footer_span']
    events=meter.record['events']
    need(md.num_row_groups==13 and md.num_rows==814741 and footer==frozen['start'] and len(events)==3 and
         events[-1]['bytes']==frozen['bytes'] and events[-1]['sha256']==frozen['sha256'],
         'EXACT_SOURCE_FOOTER_BEFORE_BODY')
    schema=md.schema.to_arrow_schema()
    physical=[]
    for g in part['groups']:
        rg=g['row_group']
        actual=md.row_group(rg)
        need(actual.num_rows==g['rows'],'D62_EXACT_GROUP_ROWS')
        spans=[]
        for f in cols:
            lo,hi,u=c.chunk(actual,f,schema.get_field_index(f),footer)
            need([lo,hi,u]==g['chunks'][f],'D62_EXACT_PHYSICAL_COLUMN_RANGE:'+f)
            spans.append((lo,hi))
        ordered=sorted(spans)
        need(all(a[1]<=b[0] for a,b in zip(ordered,ordered[1:])),'OVERLAPPING_SOURCE_CHUNK')
        physical.append(dict(group=rg,rows=g['rows'],row_start=g['file_row_start'],
                             ranges=spans,bytes=sum(b-a for a,b in spans)))
    need(sum(g['bytes'] for g in physical)==SOURCE_BODY,'GROUPS_SUM_TO_AUTHORIZED_CAP')
    return md,schema,physical


def open_meter(c,f,size,log):
    class Meter(c.RangeFile):
        def __init__(self):
            super().__init__(f,size,CAP['footer'],CAP['body'])
            self.record=log

        def read(self,n=-1):
            at=self.tell()
            b=super().read(n)
            key='footer_bytes' if self.phase=='footer' else 'body_bytes'
            self.record[key]+=len(b)
            self.record['events'].append(dict(phase=self.phase,offset=at,bytes=len(b),sha256=sha(b)))
            return b
    return Meter()


def classify(t,calendar,counts,date_by_name,ordinals):
    pcells=list(zip(t['native_security_id'].to_pylist(),t['date'].to_pylist(),
                    t['source_row_id'].to_pylist(),t['assumed_available_at'].to_pylist(),strict=True))
    for n,d,o,a in pcells:
        need(o not in ordinals,'ORIGINAL_SOURCE_ORDINAL_DUPLICATE')
        ordinals.add(o)
        loc=date_by_name[n]
        if d in loc:
            counts['duplicate_native_date_observations']+=1
        loc.add(d)
        counts['native_observed_rows']+=1
        if d not in calendar:
            counts['outside_frozen_calendar_observations']+=1
        if a is None:
            counts['assumed_clock_unknown']+=1
        elif d in calendar:
            if a==calendar[d]:
                counts['assumed_next_close_exact']+=1
            else:
                counts['assumed_clock_nonmatching_calendar']+=1
    for f in ('open','high','low','close','closeadj','closeunadj','volume'):
        oq=pc.sum(pc.invert(t[f+'_purpose_quality_ready'])).as_py() or 0
        bad=pc.sum(pc.invert(t[f+'_domain_ready'])).as_py() or 0
        counts[f+'_purpose_blocked']+=oq
        counts[f+'_domain_invalid']+=bad
        counts[f+'_source_null']+=t[f].null_count
    counts['observed_zero_volume']+=pc.sum(pc.equal(t['volume'],0.0)).as_py() or 0


def write_native_groups(p,schema,ready,path,run_id,source_group):
    # Durable source-RG unit with per-native row groups. This is the only retained price copy.
    t=ready.sort_by([('native_security_id','ascending'),('date','ascending')])
    nids=t['native_security_id'].combine_chunks().to_numpy(zero_copy_only=False)
    ids,starts,lens=np.unique(nids,return_index=True,return_counts=True)
    temp=path.with_suffix('.pending')
    loc={}
    with temp.open('xb',buffering=0) as f:
        with pq.ParquetWriter(f,schema,compression='zstd',compression_level=5,
                               use_dictionary=['ticker','source_namespace_id']) as out:
            for rg,(n,start,length) in enumerate(zip(ids,starts,lens,strict=True)):
                rows=t.slice(int(start),int(length))
                loc[str(n)]=dict(cache_row_group=rg,rows=len(rows),hash=p.exact_hash(rows),
                    day_start=rows['date'][0].as_py().isoformat(),day_end=rows['date'][-1].as_py().isoformat())
                out.write_table(rows,row_group_size=int(length))
        f.flush()
        os.fsync(f.fileno())
    need(temp.stat().st_size<space(),'SHARED_OUTPUT_CAP')
    os.replace(temp,path)
    sync(path.parent)
    b=path.read_bytes()
    same=pq.ParquetFile(pa.BufferReader(b))
    need(same.schema_arrow.equals(schema) and same.num_row_groups==len(ids),'CACHE_NATIVE_PHYSICAL_SCHEMA_READBACK')
    for label,v in loc.items():
        frame=same.read_row_group(v['cache_row_group'],use_threads=False)
        need(len(frame)==v['rows'] and p.exact_hash(frame)==v['hash']
             and set(frame['native_security_id'].to_pylist())=={int(label)},'NATIVE_PRICE_BITS_AND_ORDINAL_READBACK')
    return dict(run_id=run_id,source_group=source_group,facts=pin(path,b),rows=len(t),
                one_row_group_per_native=True,records=loc,typed_roundtrip=True)


def execute():
    need(not STALL.exists() and shutil.disk_usage(H).free>=CAP['disk']+CAP['output'],'EXISTING_ATTEMPT_OR_DISK_RESERVE')
    ptest=json.loads((H/'input_artificial_result.json').read_bytes())
    need(ptest['status']=='A73_INPUT_ARTIFICIAL_PASS' and ptest['real_source_opens']==0,
         'FIXTURE_REQUIRED_BEFORE_SOURCE')
    rx=Inputs()
    run_id='A73_INPUT_'+uuid4().hex
    before_time=time.monotonic()
    STALL.mkdir()
    (STALL/'parts').mkdir()
    journal=dict(path=str(SOURCE),opens=0,body_bytes=0,footer_bytes=0,events=[],groups=[])
    stage='controls'
    counts=Counter()
    members=[]
    out_idx=defaultdict(list)
    date_by_name=defaultdict(set)
    ordinals=set()
    save(STALL/'started.json',dict(run_id=run_id,pid=os.getpid(),command=[sys.executable,*sys.argv],caps=CAP))
    try:
        release,c,p,g2,desc,schema=frozen_context(rx)
        part,cols,selected,ever,months,flags,first=scope(rx)
        need(set(first['exact_scope']['native_ids'])<=set(ever) and cols==(*p.COLUMNS,'open'),'EXACT_SCOPE_AND_COLUMNS')
        need(stat(SOURCE)==SOURCE_STAT and SOURCE.resolve()==SOURCE,'FROZEN_BUCKET08_STAT')
        stage='public_references'
        ref,calendar=reference_copy(rx,STALL)
        stage='source_footer'
        with SOURCE.open('rb',buffering=0) as f:
            fs=os.fstat(f.fileno())
            need((fs.st_dev,fs.st_ino,fs.st_size,fs.st_mtime_ns)==SOURCE_STAT,'SOURCE_SWAP_ON_OPEN')
            journal['opens']=1
            meter=open_meter(c,f,SOURCE_STAT[2],journal)
            md,phys_schema,phys=range_check(c,meter,part,cols)
            actual_schema=schema_for_source(p,phys_schema,cols)
            save(STALL/'physical_readset.json',dict(path=str(SOURCE),stat=list(SOURCE_STAT),footer=journal['events'],
                     groups=phys,footer_prebody=True,source_file_hash_not_recomputed=True,schema=actual_schema))
            store=pq.ParquetFile(pa.PythonFile(meter,mode='r'),metadata=md,pre_buffer=False)
            bounds=dict.fromkeys(selected,END)
            for g in phys:
                stage='source_rg_'+str(g['group'])
                i=g['group']
                meter.enable_body(g['ranges'])
                original_bytes=journal['body_bytes']
                begin=time.monotonic()
                raw=store.read_row_group(i,columns=list(cols),use_threads=False)
                need(len(raw)==g['rows'] and raw.column_names==list(cols) and
                     journal['body_bytes']-original_bytes==g['bytes'],'EXACT_ONCE_SOURCE_RG_BODY')
                counts['source_arrow_bytes']+=raw.nbytes
                counts['source_rows_decoded']+=len(raw)
                filtered,offsets=p.select(raw,bounds)
                del raw
                ready=convert(p,g2,desc,schema,filtered,offsets,i,g['row_start'])
                del filtered
                counts['normalized_arrow_bytes']+=ready.nbytes
                need(journal['body_bytes']+journal['footer_bytes']+counts['source_arrow_bytes']+counts['normalized_arrow_bytes']
                    +rx.count['references']<=CAP['encoded_plus_arrow'],'ENCODED_AND_DECODED_DATA_CAP')
                classify(ready,calendar,counts,date_by_name,ordinals)
                outfile=STALL/'parts'/f'source_rg{i:02d}.parquet'
                done=write_native_groups(p,schema,ready,outfile,run_id,i)
                del ready
                done.update(source_rg_decode_calls=1,compressed_source_read_bytes=g['bytes'],elapsed_s=time.monotonic()-begin)
                entry=outfile.with_suffix('.commit.json')
                save(entry,done)
                members.append(dict(commit=pin(entry),facts=done['facts'],rows=done['rows']))
                journal['groups'].append(dict(source_group=i,source_rows=g['rows'],body_bytes=g['bytes'],
                     selected_rows=done['rows'],exact_commit=members[-1]))
                for n,x in done['records'].items():
                    out_idx[n].append(dict(x,source_group=i,path=str(outfile),part_sha256=done['facts']['sha256']))
                print(json.dumps(dict(stage='A73_RG_COMMITTED',pid=os.getpid(),rg=i,selected=done['rows'],
                     bytes=g['bytes'],rss_bytes=rss())),flush=True)
            store.close()
        journal['stat_after']=list(stat(SOURCE))
        need(journal['stat_after']==list(SOURCE_STAT) and journal['body_bytes']==SOURCE_BODY and len(journal['groups'])==13,
             'SOURCE_COMPLETENESS_AND_IDENTITY')
        stage='finish'
        need(sum(x['rows'] for x in members)==len(ordinals)==counts['native_observed_rows'],'OBSERVATION_TOTALS')
        observations={n:date_by_name.get(n,set()) for n in selected}
        qualification={str(n):[m for m,row in zip(months,flags,strict=True) if row[j]] for j,n in enumerate(selected)}
        nmeta={str(n):dict(observations=sum(x['rows'] for x in out_idx[str(n)]),
                       windows=out_idx[str(n)],ever_nasdaq_candidate=n in set(ever))
                       for n in selected}
        targets=[]
        for month,ids in first['exact_scope']['membership'].items():
            r=first['exact_scope']['scheduled_clocks'][month]
            end=date.fromisoformat(r['observation_endpoint'])
            for n in ids:
                seen=observations[n]
                targets.append(dict(period_id=month,native=n,endpoint=end.isoformat(),exact_endpoint_observed=end in seen,
                          any_pre_or_at_endpoint=any(d<=end for d in seen),score_at=r['signal_available_at']))
        need(len(targets)==604 and sum(v['observations'] for v in nmeta.values())==counts['native_observed_rows'],'FIRST_C79_SHARED_COORDINATES')
        save(STALL/'native_index.json',dict(run_id=run_id,observations=nmeta,source_carriers={
                 f'1:{g["group"]}':dict(start=g['row_start'],rows=g['rows']) for g in phys},
                 accepted_range=[START.isoformat(),END.isoformat()],native_reference_only=[n for n in selected if n not in set(ever)]))
        save(STALL/'qualification_binding.json',dict(run_id=run_id,monthly_eligible=qualification,
                 clock='conditional next close + 1 second',actual_vendor_published_at=None,rank_effect_permission=False))
        save(STALL/'firstyear_input_axis_coverage.json',dict(targets=targets,expected_keys=36844,
                  exact_endpoint_count=sum(x['exact_endpoint_observed'] for x in targets),
                  known_data_input_coverage_only=True,factor_calls=0))
        save(STALL/'input_contract.json',dict(source=desc['source'],source_ordinal='archive Parquet physical ordinal, not original CSV sequence',
               carrier_namespace={'1':str(SOURCE)},actual_available_at=None,actual_published_at=None,
               assumed_model_id=desc['availability_model_id'],unit_version=desc['unit_version'],units=desc['units'],
               open_mask=OPEN_MASK,b55_2_receipt=OPEN_SHA,open_is_float64_typed_passthrough=True,
               source_raw_flags_preserved=True,reading_formula_operand_asof_and_do_not_exceed_endpoint=True,
               candidate_role='Bucket catalog/diagnostics only. Use the frozen conditional qualification set for Nasdaq output.'))
        save(STALL/'source_read_ledger.json',dict(run_id=run_id,controls=rx.ledger,source=journal,counts=counts,
               budget=CAP,original_vendor_archives_opened=0,other_buckets_opened=0,B5_overlay_opened=0,
               B5_preseparation_opened=0,source_whole_file_rehash=0,numeric_formula_calls=0))
        save(STALL/'INPUT_COMPLETE.json',dict(status='SHARED_BUCKET08_INPUT_COMPLETE_PENDING_INDEPENDENT_QA',
             run_id=run_id,pid=os.getpid(),observations=len(ordinals),candidate_natives=354,ever_qualified_subset=106,
             natives_without_observations=sorted(n for n in selected if not observations[n]),source_groups=members,
             controls=[pin(STALL/n) for n in ('native_index.json','qualification_binding.json','firstyear_input_axis_coverage.json',
                        'input_contract.json','source_read_ledger.json','physical_readset.json')],
             public_references=ref,counts=counts,conditional_score_context=True,strict_PIT_claim=False,
             peak_rss_bytes=rss(),elapsed_seconds=time.monotonic()-before_time,input_archive_reload=False,formula_calls=0))
        print(json.dumps(dict(stage='A73_BUCKET_INPUT_COMPLETE',pid=os.getpid(),run_id=run_id,rows=len(ordinals),
                              candidates=len(selected),source_bytes=journal['body_bytes'],rss_bytes=rss())),flush=True)
    except BaseException:
        save(STALL/'failed.json',dict(stage=stage,pid=os.getpid(),run_id=run_id,source=journal,controls=rx.ledger,
                  previous_commits=members,counts=counts,rss_bytes=rss(),traceback=traceback.format_exc(),
                  recovery='Inspect committed source RG receipts first. Do not rerun already-read original RG.'))
        raise


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--source-once',action='store_true',required=True)
    ap.parse_args()
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    execute()


if __name__=='__main__':
    main()
