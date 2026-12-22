"""Exercise the D74-shaped Parquet producer and C140 readback without real data."""
from datetime import date, datetime, timedelta
from fractions import Fraction
import json
import math
import os
from pathlib import Path
from sys import argv, path

import pyarrow.parquet as pq

from production import (HERE, OLD, STC_PROFILE, calculate, digest, frozen_base,
                        require, SYNTH_BOUNDARY)


def main(out):
    path.insert(0, str(OLD))
    from seed_candidate import fixture, NATIVE

    base = frozen_base()
    req = json.loads((OLD/'mock_request_v3.json').read_bytes())
    req.update(year='2010', bucket=NATIVE%64, disk_reserve=8<<30, rss_cap=1<<30,
               output_cap=32<<20, endpoint_block=1, stc_profile=STC_PROFILE)
    _, codec, rt, frame = base.runtime(req)
    core, _, api, _, checkpoint, _ = rt
    raw, calendar, apps, _ = fixture(api.origin, constant=True)
    first=calendar[0]['date']
    extra=[]
    for n in range(1,130):
        d=date.fromisoformat(first)-timedelta(days=n)
        if d.weekday()<5:
            extra.append(d.isoformat())
    for d,next_d in zip(sorted(extra), sorted(extra)[1:]+[first]):
        extra_slot=dict(date=d,close_at=d+'T21:00:00+00:00',ready_at=next_d+'T21:00:00+00:00')
        calendar.append(extra_slot)
    calendar.sort(key=lambda r:r['date'])
    days=[x['observation_session'] for x in apps][1:]
    targets={NATIVE:days}
    req['target_sha256']=digest({str(NATIVE):days})
    out.mkdir()
    parts=[]
    windows=[]
    for i, values in enumerate((raw[:60],raw[60:])):
        d=out/f'part_{i}'
        d.mkdir()
        checkpoint.save(d,{NATIVE:values},{'only':'invented'})
        part=base.pin(d/'window.parquet')
        parts.append(part)
        with pq.ParquetFile(part['path']) as reader:
            t=reader.read_row_group(0)
        windows.append(dict(path=part['path'], part_sha256=part['sha256'], cache_row_group=0,rows=len(t),
            day_start=str(values[0]['date']),day_end=str(values[-1]['date']),hash=frame.frame_digest(t)))
    put=lambda f,x:core.put(out/f,core.wire(x))
    req.update(parts=parts, native_index=put('native_index.json',dict(accepted_range=[calendar[0]['date'],calendar[-1]['date']],
        observations={str(NATIVE):{'windows':windows}},natives_without_observations=[],
        native_coverage_unresolved=[],blocking_input_issues=False,duplicate_native_date_rows=0)),
        calendar=put('calendar.json',dict(calendar=calendar)),input_complete=put('INPUT_COMPLETE.json',{'artificial':True}))
    req['input_manifest_sha256']=digest([*parts,req['native_index'],req['calendar'],req['input_complete']])
    literal={}
    for d in days:
        closes=[Fraction.from_float(r['close']) for r in raw if r['date']<=date.fromisoformat(d)]
        require(len(closes)>50 and set(closes)=={100}, 'LITERAL_CONSTANT_CASE')
        for name,value in {'EMA':100.0,'RSI':0.0,'SMA':100.0,'STC':0.0}.items():
            literal[d,f'TALIB::{name}']=value
    put('expected_before_calculate.json',[dict(day=d,source=s,value=v) for (d,s),v in literal.items()])
    published=out/'produced'
    ready=calculate(req,published,appointments=apps[1:],targets=targets)
    keys=[]
    independent=0
    certs=0
    for ref in ready['files']:
        p=Path(ref['path'])
        if p.name!='COMMIT.json':
            continue
        cm=json.loads(p.read_bytes())
        payload=cm.get('payload',cm)
        wb=codec.Window(codec.table_from_pin(base.pin(published/str(NATIVE)/'window.parquet'),'window',32<<20))
        tabs,wb=codec.verify_payload(payload,32<<20,locators=wb)
        for r in codec.decode(tabs,wb):
            k=r['period_id'],r['security_id'],r['source_id'],r['component_id']
            keys.append(k)
            want=literal.get((k[0],k[2]))
            if want is not None:
                require(r['status']=='FINITE' and math.isclose(r['raw'],want,abs_tol=1e-12,rel_tol=1e-12),
                        'INDEPENDENT_CONSTANT_LITERAL '+repr(k))
                independent+=1
            if k[2]=='TALIB::STC':
                require(r['certificate']['enclosure']['scale_power2']==256 and r['certificate']['export_certificate']['raw']==0,
                        'STC_256_EXPLICIT')
                certs+=1
            if 'candidate_boundary' in r:
                b=r['candidate_boundary']
                require(b['status']==SYNTH_BOUNDARY and b['earliest_observed_date']==str(raw[0]['date']) and
                        b['coverage_end']==k[0] and 'checkpoint_sha256' not in b
                        and r['seed_boundary_is_ipo'] is False and r['actual_available_at'] is None,
                        'EXACT_D74_WITNESS_NO_C127_FIELDS')
    require(len(keys)==len(set(keys))==632 and independent==8 and certs==2,'FULL_WIRE_AND_LITERALS')
    result=dict(native_pid=os.getpid(),keys=len(keys),source_count=len({k[2] for k in keys}),
                independent_literals=independent,certificates_256=certs,peak_rss=ready['peak_rss'],
                prepared_files=len(ready['prepared_once']),fixture_bytes=sum(p['bytes'] for p in parts),
                produced_bytes=core.footprint(published),real_quote_reads=0,effect_calls=0)
    put('result.json',result)
    print(result,flush=True)


if __name__=='__main__':
    main(Path(argv[1]))
