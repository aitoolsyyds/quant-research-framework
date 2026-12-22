"""Freeze the independent PRICE265 2010/44 structure and sample before opening quotes."""
import csv
from collections import Counter
from datetime import datetime, timedelta
import gzip
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import resource
import shutil

for var in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS'):
    os.environ[var]='2'
import numpy as np

HERE=Path(__file__).resolve().parent
PROJECT=HERE.parents[2]
CTL=PROJECT/'中控/新中控接手_2026-12-01'
NUM=PROJECT/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
ADOPTION={'path':str(CTL/'PRICE265首次真实验收方法与输入采用_v1.json'),'bytes':8258,
          'sha256':'500671aa1168ad2b21e251d49d0fa144c84a1c1dd41af2367f3a4e9e082f1def'}
CATALOG_SHA='2f607ebe12412ed2e4240faf5228d61489003893026bb2daf4ea32fa0c8ad5d0'
CATALOG=NUM/'C_技术265六日两桶校准入口准备_v125/readset.json'
HANDOFF=HERE.parents[1]/'technical_adapter/price_production_real/validation_handoff.json'
BODY_CAP=68522800
BUCKET=44
YEAR='2010'
START='1997-12-31'
END='2010-12-31'
SAMPLE=('TALIB::EMA','TALIB::RSI','TALIB::SMA')
STC='TALIB::STC'
MIB=2**20
LEDGER=[]
OPENED=set()

def need(ok, why):
    if not ok:
        raise ValueError(why)

def wire(x):
    return json.dumps(x,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()

def digest(x):
    return sha256(wire(x)).hexdigest()

def peak_rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

def read(path, ref=None, *, role='control', cap=8*MIB):
    path=Path(path)
    need(path.is_absolute() and path==path.resolve() and path.is_relative_to(PROJECT)
         and not any('dependency_windows' in segment for segment in path.parts),'ONLY_APPROVED_CONTROL_OR_BODY_PATH')
    need(path not in OPENED,'NO_DUPLICATE_OPEN:'+path.name)
    before=path.stat()
    need(0<before.st_size<=cap and (ref is None or before.st_size==ref['bytes'] and str(path)==ref['path']),
         'EXPECTED_FILE_PREOPEN_SIZE')
    with path.open('rb') as f:
        buf=f.read(before.st_size+1)
        during=os.fstat(f.fileno())
    after=path.stat()
    ident=lambda s:(s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns)
    actual=dict(path=str(path),bytes=len(buf),sha256=sha256(buf).hexdigest())
    OPENED.add(path)
    LEDGER.append(actual|{'role':role,'opens':1})
    need(len(buf)==before.st_size and ident(before)==ident(during)==ident(after)
         and (ref is None or actual==ref),'PIN_OR_FILE_STABILITY')
    need(peak_rss()<1024*MIB,'PROCESS_RSS_CAP')
    return buf,actual

def document(ref):
    return json.loads(read(ref['path'],ref)[0])

def store(path, obj):
    data=wire(obj)+b'\n'
    need(len(data)+sum(x.stat().st_size for x in HERE.rglob('*') if x.is_file())<=64*MIB,'OUTPUT_CAP')
    need(shutil.disk_usage(HERE).free>=8*2**30+len(data),'DISK_RESERVE')
    with path.open('xb') as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    return dict(path=str(path),bytes=len(data),sha256=sha256(data).hexdigest())

def controls():
    adoption=document(ADOPTION)
    need(adoption['stage']=='calculation_correctness_only' and adoption['efficacy_authorized'] is False
         and adoption['new_full_production_enabled'] is False and adoption['body_upper_bytes']==BODY_CAP,
         'ADOPTION_STAGE_OR_BODY_BUDGET')
    handoff=json.loads(read(HANDOFF)[0])
    need(handoff['scope_pin']==adoption['scope_pin'] and handoff['formula_calls']==0
         and handoff['effects'] is False,'C_HANDOFF_SCOPE')
    meta=document(adoption['scope_pin'])
    need((meta['year'],meta['bucket'],meta['definitions'],meta['components'])==(YEAR,BUCKET,265,316)
         and meta['warmup_bound']==[START,END] and meta['body_reads_this_step']==0
         and meta['raw_archive_reads']==0 and meta['effects'] is False,'EXACT_2010_44_SCOPE')
    body=[meta['qual_npz'],*meta['parts']]
    need(body==adoption['allowed_input_bodies'] and len(body)==11 and sum(x['bytes'] for x in body)==BODY_CAP,
         'EXACT_ADOPTED_ONCE_READSET')
    return adoption,meta

def calendar(meta):
    ref=meta['calendar']
    need(ref in meta['input_controls'],'FROZEN_PUBLIC_CALENDAR_CONTROL')
    compressed,_=read(ref['path'],ref,role='public_calendar_control')
    with gzip.GzipFile(fileobj=io.BytesIO(compressed)) as f:
        rows=list(csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig')))
    pairs=list(zip(rows,rows[1:]))
    return {r['session_date']:datetime.fromisoformat(s['close'].replace('Z','+00:00')) for r,s in pairs
            if START<=r['session_date']<=END}

def catalog():
    raw,ref=read(CATALOG)
    need(ref['sha256']==CATALOG_SHA,'FROZEN_265_COMPONENT_CONTROL')
    specs=json.loads(raw)['sources']
    pairs=sorted((s['source_id'],component) for s in specs for component in s['components'])
    need(len(specs)==len({s['source_id'] for s in specs})==265
         and len(pairs)==len(set(pairs))==316,'EXACT_265_316_AXIS')
    return ref,specs,pairs

def qualified(meta, index, census, clocks):
    ref=meta['qual_npz']
    raw,_=read(ref['path'],ref,role='qualification_mask',cap=24*MIB)
    with np.load(io.BytesIO(raw),allow_pickle=False) as data:
        ids,decision,states=(data[k] for k in ('native','date','state'))
    del raw
    appointments=index['appointments']
    dates=[x['observation_session'] for x in appointments]
    need(index['actual_available_at'] is index['actual_published_at'] is None
         and index['state_codes']=={'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2}
         and dates==sorted(set(dates)) and len(dates)==252 and all(d.startswith(YEAR) for d in dates)
         and ids.shape==(21052,) and ids.dtype.kind in 'ui' and len(set(map(int,ids)))==len(ids)
         and states.shape==(252,21052) and states.dtype.kind in 'ui' and np.isin(states,[0,1,2]).all()
         and decision.tolist()==[x['decision_session'] for x in appointments],'EXACT_C136_MASK_AND_CLOCK_AXIS')
    for app in appointments:
        d=app['observation_session']
        t=clocks[d]
        need(t==datetime.fromisoformat(app['quote_ready_at'])==datetime.fromisoformat(app['qualification_asof_at'])
             and datetime.fromisoformat(app['score_at'])==t+timedelta(seconds=1) and t.date().isoformat()==app['decision_session']
             and app['actual_available_at'] is app['actual_published_at'] is None,'C136_ASOF_AND_SCORE_CLOCK')
    positions=np.flatnonzero(ids%64==BUCKET)
    need(len(positions)==309 and {int(ids[j]) for j in positions}=={r['native'] for r in census['rows']},'CENSUS_NO_DROP')
    selected={int(ids[j]):[dates[i] for i in np.flatnonzero(states[:,j]==1)] for j in positions if (states[:,j]==1).any()}
    counts={label:int((states[:,positions]==value).sum()) for value,label in enumerate(('EXCLUDED','ELIGIBLE','UNKNOWN'))}
    need(sum(map(len,selected.values()))==counts['ELIGIBLE'],'EXACT_DAILY_ELIGIBLE_AXIS')
    return dates,selected,counts,{a['observation_session']:a for a in appointments}

def metadata_boundaries(index, targets):
    need(index['accepted_range']==[START,'2025-12-31'] and index['blocking_input_issues'] is False
         and not index['native_coverage_unresolved'] and index['duplicate_native_date_rows']==0
         and index['base_clock_inconsistency_rows']==0,'KNOWN_CACHE_COVERAGE_WITHIN_SNAPSHOT')
    earliest={}
    for n in targets:
        obs=index['observations'].get(str(n))
        if obs is None:
            need(n in index['natives_without_observations'],'ABSENT_NATIVE_NEEDS_EXPLICIT_CENSUS')
            earliest[n]=None
        else:
            need(obs['windows'] and all(x['rows']>0 for x in obs['windows']),'COMPLETE_NATIVE_WINDOW_INDEX')
            earliest[n]=min(x['day_start'] for x in obs['windows'])
    return earliest

def sample_selection(dates, targets, earliest, windows, clocks):
    samples={}
    def add(n,d,rule):
        samples.setdefault((n,d),[]).append(rule)
    axis=list(clocks)
    pos={d:i for i,d in enumerate(axis)}
    def ranked(day):
        eligible=[n for n,obs in targets.items() if day in obs and earliest[n] and earliest[n]<=day]
        def fit(n):
            floor=sum(w['rows'] for w in windows[str(n)]['windows'] if w['day_end']<=day)
            span=pos[day]-pos[earliest[n]]+1
            return (-Fraction(min(span,floor),span),-span,n)
        return sorted(eligible,key=fit)
    from fractions import Fraction
    picks=Counter()
    for d,role in ((dates[0],'EARLY'),(dates[len(dates)//2],'MIDYEAR'),(dates[-1],'LATE')):
        eligible=ranked(d)
        need(len(eligible)>=3,'THREE_METADATAPRESPECIFIED_ESTABLISHED_ROUTES')
        for n in eligible[:3]:
            add(n,d,role+'_METADATA_DENSITY_THEN_SPAN_THEN_NATIVE_ID')
            picks[role]+=1
    cross=[n for n in ranked(dates[0]) if earliest[n]<'2010-01-01' and
           pos[dates[0]]-pos[earliest[n]]>=29]
    need(cross,'MUST_COVER_PREVIOUS_YEAR_WARMUP')
    for n in cross[:2]:
        add(n,dates[0],'CROSS_YEAR_WARMUP_NO_YEAR_RESET')
        if dates[1] in targets[n]:
            add(n,dates[1],'CROSS_YEAR_CONSECUTIVE_ENDPOINT')
    if cross:
        recent=[n for n in cross if earliest[n]>='2009-07-01']
        if recent:
            add(recent[0],dates[0],'SHORTER_2009_ARCHIVE_WARMUP')
    missing=sorted((d,n) for n,ds in targets.items() for d in ds if earliest[n] is None or d<earliest[n])
    if missing:
        for d,n in (missing[0],missing[-1]):
            add(n,d,'GENUINE_NO_OBSERVATION_BY_ENDPOINT')
        for n in sorted({n for _,n in missing})[:3]:
            ds=targets[n]
            if earliest[n] is not None:
                after=[d for d in ds if d>=earliest[n]]
                if after:
                    add(n,after[0],'FIRST_QUALIFIED_AFTER_PHYSICAL_ARCHIVE_BEGINS')
    coords=[dict(native=n,day=d,reasons=why,source_ids=[*SAMPLE,STC],indexed_first_day=earliest[n])
            for (n,d),why in sorted(samples.items(),key=lambda x:(x[0][1],x[0][0]))]
    return coords,missing

def full_key_hash(dates, targets, pairs):
    byday={d:[] for d in dates}
    for n,ds in targets.items():
        for d in ds: byday[d].append(f'SHARADAR:{n}')
    suffix=[wire([s,k])[1:] for s,k in pairs]
    h=sha256()
    h.update(b'[')
    first=True
    per_day={}
    for day in dates:
        securities=sorted(byday[day])
        per_day[day]=len(securities)*len(pairs)
        for security in securities:
            prefix=wire([day,security])[:-1]+b','
            block=b','.join(prefix+sc for sc in suffix)
            h.update(block if first else b','+block)
            first=False
    h.update(b']')
    return h.hexdigest(),per_day

def main():
    need(not (HERE/'PRESPECIFIED_READY.json').exists(),'IMMUTABLE_EXISTING_PRESPECIFICATION')
    adoption,meta=controls()
    clocks=calendar(meta)
    catalog_ref,specs,components=catalog()
    idx=document(meta['qual_index'])
    census=document(meta['census'])
    index=document(meta['native_index'])
    dates,targets,qual_counts,apps=qualified(meta,idx,census,clocks)
    earliest=metadata_boundaries(index,targets)
    sample,missing=sample_selection(dates,targets,earliest,index['observations'],clocks)
    need(not missing or any('GENUINE_NO_OBSERVATION_BY_ENDPOINT' in x['reasons'] for x in sample),
         'MISSING_HISTORY_MUST_HAVE_AN_EXPLICIT_ACTUAL_SAMPLE')
    full_sha,per_day=full_key_hash(dates,targets,components)
    target_wire={str(n):ds for n,ds in sorted(targets.items())}
    selected_hash=digest([[c['day'],f"SHARADAR:{c['native']}",s,'outReal'] for c in sample for s in sorted(c['source_ids'])])
    plan=dict(status='PRESPECIFIED_BEFORE_MARKET_PARTS',year=YEAR,bucket=BUCKET,origin='REAL',components=316,sources=265,
              observations=252,eligible_security_dates=qual_counts['ELIGIBLE'],qualification_states=qual_counts,
              component_keys=sum(per_day.values()),component_key_sha256=full_sha,
              component_key_encoding='SHA256 compact JSON of lexicographically sorted [period_id, security_id, source_id, component_id]',
              daily_component_keys=per_day,target_sha256=digest(target_wire),targets=target_wire,
              qualification_index=meta['qual_index'],quote_parts=meta['parts'],mask=meta['qual_npz'],
              catalogue_pin=catalog_ref,profiles=adoption['method_profiles'],
              catalog_components=components,appointments=apps,
              true_no_history_pairs=[[d,n] for d,n in missing],true_no_history_component_keys=len(missing)*316,
              indexed_first_physical_by_target={str(n):d for n,d in earliest.items()},
              coordinates=sample,prespecified_sample_key_sha256=selected_hash,
              sample_policy='Early/mid/late with greatest conservative indexed density, tie longest prefix then lowest ID. Add independent previous-year and absent anchors. Frozen before any price read.',
              quote_part_reads=0,original_quote_reads=0,formula_calls=0,effects=False,read_ledger=LEDGER)
    need(sum(per_day.values())==316*qual_counts['ELIGIBLE'],'EXACT_KEY_COUNT')
    out=store(HERE/'PRESPECIFIED_READY.json',plan)
    print(json.dumps(dict(pid=os.getpid(),plan=out,keys=plan['component_keys'],natives=len(targets),
          no_history=plan['true_no_history_component_keys'],coords=len(sample),peak_rss=peak_rss(),
          mask_reads=sum(r['role']=='qualification_mask' for r in LEDGER),price_reads=0),ensure_ascii=False),flush=True)

if __name__=='__main__':
    main()
