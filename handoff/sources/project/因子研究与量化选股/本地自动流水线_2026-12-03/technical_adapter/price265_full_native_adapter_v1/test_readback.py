"""Independent traversal and negative storage tests on the owned annual fixture."""
from collections import Counter
import json
import os
from pathlib import Path

from annual import HERE,PRODUCER
from compact import Book,need,read_committed


def main():
    base=PRODUCER.frozen_base()
    fixture=HERE/'public_fixture'
    req=base.obj(base.pin(PRODUCER.OLD/'mock_request_v3.json'))
    req['mode']='synthetic'
    _,c,_,_=base.runtime(req)
    root=base.obj(base.pin(fixture/'year/READY.json'))
    nref,=root['natives']
    owned=Path(nref['path']).parent
    native=base.obj(nref)
    win=c.Window(c.table_from_pin(base.pin(owned/'coordinate_window.parquet'),'window',16<<20))
    book=Book(c)
    total=0
    states=Counter()
    days=set()
    sizes=Counter()
    for ref in native['blocks']:
        cm=base.obj(ref)
        folder=Path(ref['path']).parent
        if not total:
            for sub,pattern in ((cm|dict(tables={k:v|dict(sha256='0'*64) for k,v in cm['tables'].items()}),'COMPACT_MEMBER_PIN'),
                                (cm|dict(tables={k:v|dict(bytes=129<<20) for k,v in cm['tables'].items()}),'COMPACT_ENCODED_PARTITION_CAP')):
                try:
                    read_committed(c,sub,folder,Book(c),win,absorb=True)
                except ValueError as err:
                    need(str(err)==pattern,'EXACT_STORAGE_REJECTION '+repr(err))
                else:
                    raise ValueError('TAMPER_ACCEPTED')
        def visit(row):
            if row['source_id']=='TALIB::STC' and row['status']=='FINITE':
                need(row['certificate']['enclosure']['scale_power2']==256,'RESTORED_256BIT_CERTIFICATE')
                sizes['finite_stc_verified']+=1
        keys,n=read_committed(c,cm,folder,book,win,absorb=True,visit=visit)
        for k,p in cm['tables'].items():
            sizes[k]+=p['bytes']
        for d in cm['dates']:
            need(d not in days and sum(x[0]==d for x in keys)==316,'FIRST_ONLY_DAILY_COMPONENTS')
            days.add(d)
        total+=len(keys)
        states.update(n)
    need(total==79632 and len(days)==252 and states==root['states'] and sizes['finite_stc_verified']>0,
         'EXACT_COMPONENT_YEAR_AND_STATE_STC')
    report=dict(pid=os.getpid(),keys=total,days=len(days),byte_roundtrip_exact=True,
                no_original_carrier_read=True,sizes=dict(sizes),states=dict(states),tamper_failures=2,effects=False)
    with (fixture/'readback_final.json').open('xb') as f:
        f.write(PRODUCER.wire(report)+b'\n')
    print(json.dumps(report),flush=True)


if __name__=='__main__':
    main()
