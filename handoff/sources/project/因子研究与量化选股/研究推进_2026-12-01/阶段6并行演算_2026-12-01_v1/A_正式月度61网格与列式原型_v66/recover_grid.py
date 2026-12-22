"""Recover the qualification summary from committed local bitmaps only."""
from pathlib import Path
import json
import os
import time

import numpy as np
from local_io import HERE, Inputs, MIB, ref, rss, save
from qualifying_grid import prepare, write_grid, MASTER_SIZE, PERIODS

def main():
    start=time.monotonic()
    failure=json.loads((HERE/'qualification_failure.json').read_text())
    assert 'Object of type int64 is not JSON serializable' in failure['traceback']
    inputs=Inputs(dict(control=64*MIB))
    a,b,schedule,entry,_=prepare(inputs)
    assert a==failure['reads']['month_end']['source'] and b==failure['reads']['next_session']['source']
    assert all(x['opens']==1 and x['source_stat_stable'] for x in failure['reads'].values())
    assert failure['arrow_before_failure']['total']==154298973
    path=HERE/'eligibility_axes.npz'
    with np.load(path,allow_pickle=False) as f:
        ids=f['ids']
        assert f['periods'].tolist()==PERIODS and len(ids)==MASTER_SIZE and (ids[1:]>ids[:-1]).all()
        lanes={}
        for lane in ('month_end','next_session'):
            values={}
            for k in ('eligible','unknown','paired','transition'):
                name=lane+'_'+k
                shape=(len(PERIODS),MASTER_SIZE)
                a=np.unpackbits(f[name],axis=1,bitorder='little')[:,:MASTER_SIZE] if name in f else np.zeros(shape,dtype=bool)
                assert a.shape==shape
                values[k]=a.view(bool)
            lanes[lane]=values
    counts=write_grid(ids,lanes['month_end'],lanes['next_session'],schedule,entry)
    save('qualification_run.json',dict(
        status='PROJECTED_ALL_QUALIFICATION_KEYS_ONCE_AND_RECOVERED_FROM_OWNED_BITMAPS',
        source_attempt=dict(pid=failure['pid'],actual_exit=1,terminal_tool='203beb',
                            outcome='Both qualified key projections and bitmap commit finished; final JSON serialization failed.',
                            reading_ledger='qualification_failure.json',logged_arrow_bytes=failure['arrow_before_failure'],
                            compressed_body_bytes=sum(x['meter']['body'] for x in failure['reads'].values()),
                            footer_bytes=sum(x['meter']['footer'] for x in failure['reads'].values()),
                            whole_source_rehashes=0),
        recovered=dict(pid=os.getpid(),actual_exit=0,elapsed_seconds=time.monotonic()-start,
                       own_bitmap=ref(path),source_qualification_reopens=0,metadata_control_reads=inputs.reads,peak_rss_bytes=rss()),
        counts=counts,full_factor_calls=0,labels=0,effects=0))
    print(json.dumps(dict(stage='A66_QUALIFICATION_RECOVERED',pid=os.getpid(),counts=counts,rss=rss()),ensure_ascii=False),flush=True)

if __name__=='__main__':
    main()
