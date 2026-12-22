"""Build one MONTH61 runner plan from the frozen qualification metadata."""
from datetime import date, datetime, timedelta
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np


HERE=Path(__file__).resolve().parent
C79=HERE.parent/'C_正式MONTH61资格批次轴_v79'
A66=HERE.parent/'A_正式月度61网格与列式原型_v66'
C79_SHA='7368e59f9cb616800d51b472b92df0f9ed08526686064d7dcec1567d65d2c82e'
A66_SHA='ea8acad0e6ca15c2c8b1875cc475408ab9f04a1b45f2241a1be70dae57d05b28'
GLOBAL_KEYS=29870297
YEARS=range(2010,2026)
BUCKETS=range(64)
MONTHS=tuple(f'{y}{m:02}' for y in YEARS for m in range(1,13))
MAX_KEYS=2048
NY=ZoneInfo('America/New_York')


def wire(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def digest(value):
    return sha256(wire(value)).hexdigest()


def need(ok,reason):
    if not ok:
        raise ValueError(reason)


def make_plan(bucket,year,membership,clocks,sources):
    need(type(bucket) is type(year) is int and bucket in BUCKETS and year in YEARS,'BUCKET_YEAR')
    months=[f'{year}{m:02}' for m in range(1,13)]
    need(set(membership)==set(clocks)==set(months),'EXACT_YEAR_MONTHS')
    need(list(sources)==sorted(set(sources)) and len(sources)==61,'EXACT_61_SOURCE_AXIS')
    for month in months:
        ids=membership[month]
        need(ids==sorted(set(ids)) and all(type(n) is int and n>0 and n%64==bucket for n in ids),
             'EXACT_BUCKET_MEMBERSHIP')
        row=clocks[month]
        score,qual,close=[datetime.fromisoformat(row[k]) for k in (
            'score_at','qualification_model_at','baseline_B53_at')]
        endpoint=date.fromisoformat(row['observation_endpoint'])
        need(all(t.utcoffset() is not None for t in (score,qual,close)) and
             score==qual==close+timedelta(seconds=1) and row['actual_qualification_published_at'] is None and
             endpoint.strftime('%Y%m')==month and endpoint<score.astimezone(NY).date(),
             'EXACT_CONDITIONAL_CLOCKS')
    ids=sorted({n for m in months for n in membership[m]})
    allkeys=[(m,n,s,'raw') for m in months for n in membership[m] for s in sources]
    scheduled={m:dict(observation_endpoint=clocks[m]['observation_endpoint'],
                      observation_ready_at=clocks[m]['baseline_B53_at'],
                      signal_available_at=clocks[m]['score_at'],
                      qualification_model_clock=clocks[m]['qualification_model_at'])
               for m in months}
    phase_keys={}
    for label,group_months in (('H1',months[:6]),('H2',months[6:])):
        keys=[k for k in allkeys if k[0] in group_months]
        totals={}
        for month in group_months:
            for native in membership[month]:
                totals[native]=totals.get(native,0)+len(sources)
        groups=[]
        selected=[]
        size=0
        for native,nkeys in sorted(totals.items()):
            if size+nkeys>MAX_KEYS:
                groups.append(selected)
                selected,size=[],0
            selected.append(native)
            size+=nkeys
        if selected:
            groups.append(selected)
        nodes=[]
        for number,group in enumerate(groups,1):
            subset=[k for k in keys if k[1] in group]
            nodes.append(dict(sequence=number,native_ids=group,keys=len(subset),
                              expected_canonical_key_sha256=digest(subset)))
        phase_keys[label]=dict(periods=group_months,keys=len(keys),key_sha256=digest(keys),microbatches=nodes)
    return dict(exact_scope=dict(bucket=bucket,year=year,months=months,membership=membership,
                eligible_security_months=len(allkeys)//len(sources),source_ids=list(sources),
                keys=len(allkeys),canonical_keys_sha256=digest(allkeys),native_ids=ids,
                scheduled_clocks=scheduled),phase_keys=phase_keys)


def load_frozen(path,ref):
    raw=path.read_bytes()
    pin=ref if type(ref) is str else ref['sha256']
    need(sha256(raw).hexdigest()==pin and (type(ref) is str or len(raw)==ref['bytes']),'FROZEN_CONTROL:'+str(path))
    return raw


def authority():
    c={r['relative_path']:r for r in json.loads(load_frozen(C79/'delivery_manifest.json',C79_SHA))['files']}
    a={r['relative_path']:r for r in json.loads(load_frozen(A66/'delivery_manifest.json',A66_SHA))['files']}
    recipe=json.loads(load_frozen(C79/'axis_recipe.json',c['axis_recipe.json']))
    rows=json.loads(load_frozen(C79/'batch_summaries_1024.json',c['batch_summaries_1024.json']))
    axis={(r['bucket'],int(r['year'])):r for r in rows}
    need(len(rows)==len(axis)==1024 and set(axis)=={(b,y) for b in BUCKETS for y in YEARS} and
         sum(r['output_rows'] for r in rows)==recipe['global_denominator']['keys']==GLOBAL_KEYS,
         'FULL_C79_AUTHORITY')
    raw=load_frozen(A66/'eligibility_axes.npz',a['eligibility_axes.npz'])
    with np.load(BytesIO(raw),allow_pickle=False) as f:
        natives=f['ids']
        need(f['periods'].tolist()==list(MONTHS) and natives.dtype==np.int64 and len(natives)==21052 and
             np.all(natives[:-1]<natives[1:]),'EXACT_A66_BITMAP_AXES')
        flags={}
        for name in ('eligible','transition'):
            packed=f['next_session_'+name]
            need(packed.shape==(len(MONTHS),(len(natives)+7)//8) and packed.dtype==np.uint8,'EXACT_BITMAP_LAYOUT')
            flags[name]=np.unpackbits(packed,count=len(natives),axis=1,bitorder='little')
    return recipe,axis,natives,flags,c,a


def formal_plan(bucket,year,loaded):
    recipe,axis,natives,flags,c,a=loaded
    idx=[i for i,m in enumerate(MONTHS) if int(m[:4])==year]
    belongs=natives%64==bucket
    membership={MONTHS[i]:natives[belongs & (flags['eligible'][i]==1)].tolist() for i in idx}
    plan=make_plan(bucket,year,membership,{m:recipe['clocks'][m] for m in membership},recipe['source_ids'])
    scope=plan['exact_scope']
    summary=axis[bucket,year]
    need(scope['keys']==summary['output_rows'] and scope['canonical_keys_sha256']==summary['canonical_key_sha256'] and
         len(scope['native_ids'])==summary['unique_native_this_year'] and
         all(len(ids)==summary['months'][m]['eligible'] for m,ids in membership.items()),'EXACT_C79_BATCH_SUMMARY')
    samples={}
    for i in idx:
        month=MONTHS[i]
        eligible=membership[month]
        chosen=eligible[:2]
        transition=set(natives[belongs & (flags['transition'][i]==1)].tolist())
        extra=next((n for n in eligible if n in transition and n not in chosen),None)
        if extra is not None:
            chosen.append(extra)
        samples[month]=chosen
    plan.update(authority=dict(c79_manifest_sha256=C79_SHA,a66_manifest_sha256=A66_SHA,
          c79_batch_summary_sha256=c['batch_summaries_1024.json']['sha256'],
          a66_eligibility_bits_sha256=a['eligibility_axes.npz']['sha256'],
          total_bucket_years=1024,total_keys=GLOBAL_KEYS),
          independent_sample=dict(rule='C79 first two eligible plus first additional transition, preoutcome',
              by_month=samples,keys=sum(map(len,samples.values()))*len(scope['source_ids'])))
    return plan
