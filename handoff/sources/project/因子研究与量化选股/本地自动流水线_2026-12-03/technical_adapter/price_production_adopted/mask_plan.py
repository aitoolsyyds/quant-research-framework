"""Freeze the adopted bucket 44 output coordinates from the one approved roster read."""
from collections import Counter
from hashlib import sha256
import io
import json
from pathlib import Path

import numpy as np

HERE=Path(__file__).resolve().parent
PROJECT=HERE.parents[2]
CTL=PROJECT/'中控/新中控接手_2026-12-01'
ADOPTION=CTL/'PRICE265首次真实验收方法与输入采用_v1.json'
ADOPTION_SHA='500671aa1168ad2b21e251d49d0fa144c84a1c1dd41af2367f3a4e9e082f1def'
OUT=HERE/'bucket_2010_44_targets.json'


def wire(o):
    return json.dumps(o,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def need(ok,reason):
    if not ok:
        raise ValueError(reason)


def ref(path, raw):
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def body(p, limit):
    path=Path(p['path'])
    need(path.is_absolute() and path.resolve()==path and path.is_relative_to(PROJECT)
         and path.name!='dependency_windows.json' and path.stat().st_size==p['bytes'] and p['bytes']<=limit,
         'PIN_PATH_AND_BODY_CAP')
    with path.open('rb') as f:
        raw=f.read(p['bytes']+1)
    need(ref(path,raw)==p,'EXACT_PIN')
    return raw


def root():
    a=ADOPTION.read_bytes()
    need(sha256(a).hexdigest()==ADOPTION_SHA,'ADOPTED_METHOD')
    online=json.loads(a)
    d=json.loads(body(online['scope_pin'],64<<10))
    need(online['status']=='ADOPTED_METHOD_AND_BOUNDED_INPUTS_FOR_LOCAL_PROGRAM_VALIDATION'
         and online['efficacy_authorized'] is False and online['new_full_production_enabled'] is False
         and [d['qual_npz'],*d['parts']]==online['allowed_input_bodies']
         and d['bucket']==44 and d['year']=='2010','EXACT_CENTRAL_SCOPE')
    return ref(ADOPTION,a),online,d


def main():
    need(not OUT.exists(),'EXCLUSIVE_TARGET_PLAN')
    adopted,adoption,scope=root()
    pin=scope['qual_npz']
    idx=json.loads(body(scope['qual_index'],1<<20))
    census=json.loads(body(scope['census'],1<<20))
    raw=body(pin,24<<20)
    with np.load(io.BytesIO(raw),allow_pickle=False) as z:
        native=z['native']
        date=z['date'].tolist()
        state=z['state']
    clocks=idx['appointments']
    observations=[r['observation_session'] for r in clocks]
    need(len(native)==21052 and native.dtype==np.dtype('int64') and len(set(map(int,native)))==len(native)
         and state.shape==(252,len(native)) and state.dtype==np.dtype('uint8') and np.isin(state,[0,1,2]).all()
         and date==[r['decision_session'] for r in clocks] and date==[r['date'] for r in idx['dates']]
         and observations==sorted(set(observations)) and observations[0]=='2010-01-04' and observations[-1]=='2010-12-31'
         and all(x['actual_available_at'] is x['actual_published_at'] is None and not x['strict_known_at_proven'] for x in clocks)
         and idx['state_codes']=={'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2},'QUALIFICATION_AXES')
    pos=native%64==44
    ids=native[pos]
    need(len(ids)==309 and set(map(int,ids))=={x['native'] for x in census['rows']},'EXACT_BUCKET_CENSUS')
    cube=state[:,pos]
    chosen={}
    per_date={}
    sums=Counter()
    global_counts=Counter()
    for j,day in enumerate(observations):
        counted={label:int((state[j]==code).sum()) for label,code in idx['state_codes'].items()}
        need(counted=={name:idx['dates'][j]['counts'].get(name,0) for name in counted},'FULL_QUALIFICATION_DATE_COUNT')
        row={label:int((cube[j]==code).sum()) for label,code in idx['state_codes'].items()}
        per_date[day]=row
        sums.update(row)
        global_counts.update(counted)
    for j,sec in enumerate(ids):
        days=[d for d,k in zip(observations,cube[:,j],strict=True) if k==1]
        if days:
            chosen[str(sec)]=days
    target_counts=sum(map(len,chosen.values()))
    need(target_counts==sums['ELIGIBLE'] and sum(sums.values())==252*309,'TARGET_SCOPE_TOTAL')
    data=dict(status='EXACT_ADOPTED_BUCKET_YEAR_OUTPUT_MASK_ONLY',year='2010',bucket=44,days=252,
              adoption=adopted,input_scope=adoption['scope_pin'],qualification_pin=pin,
              qualification_index=scope['qual_index'],targets=chosen,target_sha256=sha256(wire(chosen)).hexdigest(),
              per_date=per_date,bucket_counts=sums,whole_year_counts=global_counts,
              components=316,component_keys=target_counts*316,eligible_natives=len(chosen),
              qualification_body_reads=1,qualification_body_bytes=len(raw),quote_body_reads=0,formula_calls=0,effects=False)
    with OUT.open('xb') as f:
        f.write(wire(data)+b'\n')
    print(dict(pin=ref(OUT,OUT.read_bytes()),counts=dict(sums),eligible_natives=len(chosen),keys=data['component_keys']))


if __name__=='__main__':
    main()
