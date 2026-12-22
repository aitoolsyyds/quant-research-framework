"""Create invented D74-shaped row-group metadata and a C136-shaped roster."""
from collections import defaultdict
from datetime import date
import json
from hashlib import sha256
from pathlib import Path
import sys
import numpy as np
import pyarrow.parquet as pq

from annual import HERE,PROJECT,BASE,CODEC,STAGE,TASK,pin,module

sys.path.insert(0,str(BASE.parent))
from public_fixture import fixture,ema_literal,NATIVE

OUT=HERE/'mock_inputs'
OUTPUT=HERE/'outputs'/'synthetic_prepared_v1'
FAMILY='PRICE265-PUBLIC'


def write(path,v):
    with path.open('x') as w:json.dump(v,w,ensure_ascii=False,indent=2);w.write('\n')
    return pin(path)


def main():
    b=module(pin(BASE),'_build_mock_base')
    rt=b.runtime(artificial=True)
    core,plan,api,_,checkpoint,_=rt
    cal,ra,_,all_apps,chosen=fixture(api.origin)
    apps=[x for x in all_apps if x['observation_session'].startswith('2019-')]
    valid=[a for a in chosen if a.startswith('2019-')]
    OUT.mkdir()
    first,second=map(lambda pivot:[x for x in ra if (x['date']<date(2018,8,1))==pivot],(True,False))
    frame=core.frozen_module(plan['upstream_code']['frame'],'_synthetic_prepare_frames')
    pins=[]
    windows=[]
    for k,rows in enumerate((first,second)):
        d=OUT/f'source_rg{k:02d}'
        d.mkdir()
        checkpoint.save(d,{NATIVE:rows},{'mock':True,'group':k})
        p=d/'window.parquet'
        f=pin(p)
        t=pq.ParquetFile(p).read_row_group(0)
        pins.append(f)
        windows.append(dict(path=str(p),part_sha256=f['sha256'],cache_row_group=0,rows=len(t),
            day_start=str(t['date'][0].as_py()),day_end=str(t['date'][-1].as_py()),hash=frame.frame_digest(t)))
    key=dict(observations={str(NATIVE):{'windows':windows}},blocking_input_issues=False,
             native_coverage_unresolved=[],duplicate_native_date_rows=0,natives_without_observations=[])
    idx=write(OUT/'native_index.json',key)
    census=write(OUT/'native_census.json',{'rows':[{'native':NATIVE}]})
    calendar=write(OUT/'calendar.json',dict(calendar=cal))
    complete=write(OUT/'qual_index.json',
        dict(policy='MOCK_C136',appointments=apps,state_codes={'ELIGIBLE':1,'EXCLUDED':0,'UNKNOWN':2},
            actual_available_at=None,actual_published_at=None))
    g=OUT/'qual.npz'
    np.savez_compressed(g,native=np.array([NATIVE],dtype='int64'),date=np.array([a['decision_session'] for a in apps]),
        state=np.array([[1 if a['observation_session'] in valid else 0] for a in apps],dtype='uint8'))
    gs=[]
    for d in valid:
        for s,x in [('EMA',ema_literal(ra,d)),('RSI',100)]:
            gs.append(dict(key=[d,f'SHARADAR:{NATIVE}',f'TALIB::{s}','outReal'],state='FINITE',expected=x))
    gold=write(OUT/'expected_before_compute.json',dict(status='FROZEN_INDEPENDENT_PRICE_EXPECTED',mode='synthetic',
                  year='2019',bucket=NATIVE%64,component_count=316,seed_profile=core.FIXED,before_production=True,expected_rows=gs))
    identity=sha256(core.wire([*pins,idx,census,calendar,complete,pin(g)])).hexdigest()
    req=dict(stage=STAGE,efficacy_authorized=False,mode='synthetic',year='2019',bucket=NATIVE%64,
       sources=265,components=316,task_id=TASK,family=FAMILY,output=str(OUTPUT),snapshot='B54_FIXTURE_C125',
       endpoint_block=1, code={'batch':pin(BASE),'codec':pin(CODEC)},component_catalog=pin(b.PLAN),
       calendar=calendar,native_index=idx,census=census,qual_index=complete,qual_npz=pin(g),
       parts=pins,input_manifest_sha256=identity,independent_expected=gold,
       mask_encoded_cap=2<<20,prepared_encoded_cap=2<<20,arrow_cap=256<<20,codec_cap=16<<20,
       rss_cap=2<<30,output_cap=16<<20)
    f=write(HERE/'mock_request.json',req)
    print(f)


if __name__=='__main__':
    main()
