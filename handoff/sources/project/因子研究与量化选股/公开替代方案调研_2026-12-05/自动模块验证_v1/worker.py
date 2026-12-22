"""WMA30/2020 scoped adapter for the existing scheduler/checkpoint protocol."""
from pathlib import Path
from types import SimpleNamespace
import hashlib, importlib.util, json, math, os, sys, time

H = Path(__file__).resolve().parent
ROOT = H.parents[2]
BASE = ROOT / '因子研究与量化选股/本地自动流水线_2026-12-03'
NUM = ROOT / '因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
sys.path.insert(0, str(BASE/'runtime_multifamily_v1/checkpoint_v1'))
sys.path.insert(0, str(H.parent/'有界验证_v1/deps'))
import checkpoint as ck
import numpy as np
import pyarrow.parquet as pq

PACKET = NUM/'A_共享价格计算组_v2/shared_OHLCV_cache_v1/OHLCV_grid_REAL.parquet'
PACKET_SHA = '18c4bc6a6146eb0a799db399a0fd1ad3da07192fc7babb2598db970f808f2dae'

def load(name, path):
    s=importlib.util.spec_from_file_location(name,path)
    m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def read_input():
    assert hashlib.sha256(PACKET.read_bytes()).hexdigest()==PACKET_SHA
    rows=pq.read_table(PACKET).to_pylist()
    ids=sorted({r['native_security_id'] for r in rows})
    grid={sid:sorted([r for r in rows if r['native_security_id']==sid],key=lambda r:r['session_date']) for sid in ids}
    assert len(rows)==17367 and all(len(rr)==5789 for rr in grid.values())
    targets={f'2020{m:02}':[(sid,i)for sid,rr in grid.items()for i,r in enumerate(rr)
                            if r['session_date'].year==2020 and r['session_date'].month==m]
             for m in range(1,13)}
    return rows,grid,targets

def key_digest(keys,grid):
    return hashlib.sha256(ck.wire([(sid,str(grid[sid][i]['session_date'].date()))for sid,i in keys])).hexdigest()

def pack(sid,i,grid,raw,status,reasons,latest):
    r=grid[sid][i]
    return dict(native_security_id=sid,source_id='TALIB::WMA',session_date=str(r['session_date'].date()),
                raw=raw,status=status,reasons=reasons,period=30,input_basis='stocks.close split-adjusted',
                input_sha256=PACKET_SHA,origin='REAL',signal_available_at=r['calendar_assumed_available_at'].isoformat(),
                latest_input_available_at=latest,
                dependency_grid_indices=list(range(i-29,i+1)))

def prepare_original(rows):
    # Import the same production pure evaluation path; do not construct unrelated candle/recursive modules.
    f=load('_module_wma_original_finite',NUM/'C_有限窗口135共享上下文_v39/component.py')
    real=load('_module_wma_real_context',NUM/'C_REAL价格265共享接入_v44/bridge.py')
    rt=SimpleNamespace(f=f,_Context=f.Context)
    ctx=real.RealContext(rt,rows,test_only=False)
    return f,ctx

def calculate(mode,rows,grid,targets,months):
    f,ctx=prepare_original(rows);route=f.ROUTES['TALIB::WMA'];kernel=f.named('ta17_requirements')
    batch={}
    if mode=='batch':
        import talib
        talib.set_compatibility(0);talib.set_unstable_period('ALL',0)
        for sid,rr in grid.items():
            x=np.array([ctx.rows[f'SHARADAR:{sid}',i]['fields']['close']['value']
                        if r['source_observation_present'] and
                        ctx.rows[f'SHARADAR:{sid}',i]['fields']['close']['state']=='VALID' and
                        r['close'] is not None and r['close']>0 else np.nan
                        for i,r in enumerate(rr)],dtype=np.float64)
            y=np.full(len(x),np.nan)
            bounds=np.flatnonzero(np.diff(np.r_[False,np.isfinite(x),False]))
            for lo,hi in zip(bounds[::2],bounds[1::2]):
                if hi-lo>=30:y[lo:hi]=talib.WMA(x[lo:hi],timeperiod=30)
            batch[sid]=y
    answer={}
    for month in months:
        result=[]
        for sid,i in targets[month]:
            q=dict(period_id=month,index=i,signal_at=ctx.cal[i]['ready_at'],output_ids=[f'SHARADAR:{sid}'])
            ctx.reset(f'SHARADAR:{sid}',q)
            if mode=='original':
                z=f.technical(route,ctx)[0]
                raw=z['raw'];status={'VALID':'FINITE','NULL':'SOURCE_NULL','HELD':'HELD'}[z['status']]
                reasons=z['reason_codes'];latest=z['latest_input_available_at']
            else:
                ctx.leafs({'close':list(range(i-29,i+1))})
                state='HELD_TYPED_DEPENDENCY' if ctx.held else kernel.usable_window('WMA',[
                    dict(source_observation_present=grid[sid][j]['source_observation_present'],
                         close=ctx.get('close',j,False),field_issue_mask=0,
                         assumed_available_at=f.CLOCK(ctx.cal[j]['ready_at']))for j in range(i-29,i+1)],f.CLOCK(q['signal_at']))
                raw=float(batch[sid][i]) if state=='VALID' else None
                assert raw is None or math.isfinite(raw)
                status='HELD' if ctx.held else 'FINITE' if raw is not None else 'SOURCE_NULL'
                reasons=sorted(set(ctx.held))or([state]if raw is None else[])
                latest=None if ctx.latest is None else ctx.latest.isoformat()
            result.append(pack(sid,i,grid,raw,status,reasons,latest))
        answer[month]=result
    return answer

def expected(sid,i,grid):
    # Independent mathematics and independent quality/clock selection; no producer context or TA-Lib.
    rr=grid[sid];held=False;missing=False;values=[]
    signal=rr[i]['calendar_assumed_available_at']
    for r in rr[i-29:i+1]:
        value=r['close'];obs=r['source_observation_present'];mask=r['field_issue_mask'];q=r['close_purpose_quality_ready']
        at=r['assumed_available_at'] if r['assumed_available_at']is not None else r['calendar_assumed_available_at']if not obs else None
        if at is None or at<r['calendar_assumed_available_at']or at>signal:held=True
        if obs and (r['native_key_state']not in ['EXACT_SNAPSHOT_JOIN','EXACT_RECONCILED_SNAPSHOT_CLASS']
                    or type(q)is not bool or type(mask)is not int):held=True
        elif not obs or not q or mask&776 or value is None or not math.isfinite(value)or value<=0:missing=True
        if value is not None and math.isfinite(value):values.append(value)
    if held:return 'HELD',None
    if missing:return 'SOURCE_NULL',None
    assert len(values)==30
    return 'FINITE',math.fsum((j+1)*v for j,v in enumerate(values))/465

def main():
    phase,path,root,mode,fault=sys.argv[1:]
    out=Path(path);root=Path(root);env=ck.scheduler_env(phase,root,'module.wma.')
    started=time.perf_counter();rows,grid,targets=read_input()
    periods={month:{'0':key_digest(keys,grid)}for month,keys in targets.items()}
    identity=dict(schema=ck.SCHEMA,task_id=env['task'],task_identity=env['identity'],
                  policy='REAL_WMA30_3SEC_2020_ONLY_NO_EFFICACY',bucket_keys=periods)
    def validate(month,bucket,folder,read_data,original_attempt=None):
        commit,ref=ck.document(folder/'commit.json')
        assert commit['period']==month and commit['bucket']==bucket==0 and commit['key_sha256']==periods[month]['0']
        if read_data:
            data,pin=ck.document(folder/'payload.json')
            assert pin==commit['payload'] and len(data['rows'])==len(targets[month])
        return ref
    if phase=='check':
        result,ref,pins=ck.complete_for_check(out,identity,env,validate)
        structures=numeric=0;states={};keys=set()
        for month,slots in result['commits'].items():
            p=Path(slots['0']['path']).parent;data=ck.document(p/'payload.json')[0]['rows']
            assert len(data)==len(targets[month])
            for row,(sid,i)in zip(data,targets[month]):
                state,value=expected(sid,i,grid);key=sid,row['session_date'];assert key not in keys;keys.add(key)
                assert (row['native_security_id'],row['source_id'],row['session_date'],row['period'],row['input_sha256'],row['origin'],row['dependency_grid_indices'])==(
                    sid,'TALIB::WMA',str(grid[sid][i]['session_date'].date()),30,PACKET_SHA,'REAL',list(range(i-29,i+1)))
                assert row['signal_available_at']==grid[sid][i]['calendar_assumed_available_at'].isoformat()
                assert row['latest_input_available_at'] is None or row['latest_input_available_at']<=row['signal_available_at']
                assert row['status']==state and ((row['raw']is None and value is None)or
                    (type(row['raw'])is float and value is not None and math.isclose(row['raw'],value,abs_tol=1e-12,rel_tol=1e-10))),('INDEPENDENT_NUMERIC_OR_STATE_DIFFERENCE',key,row['raw'],value)
                structures+=1;numeric+=1;states[state]=states.get(state,0)+1
        counts={k:dict(mode=m,checked=structures,expected=sum(map(len,targets.values())),differences=0)
                for k,m in [('structure','full'),('numeric','prespecified_sample')]}
        # All WMA keys in this bounded module independently compared; not all project keys.
        ck.final_write(root/f'CHECK_DETAIL_{env["index"]}.json',dict(keys=structures,states=states,
                       full_module_arithmetic=True,seconds=time.perf_counter()-started))
        ck.final_write(env['receipt'],dict(schema_version=1,task_id=env['task'],task_identity=env['identity'],
            status='passed',complete=True,scope=dict(stage='calculation_correctness_only',family='PRICE265',efficacy_authorized=False),
            observed=dict(counts=counts,versions={'module':'WMA30_SCOPED_v1'},pins=[ref,*pins]),
            comparison=dict(mode='original_tolerance',passed=True),limitations=['One WMA indicator, three securities, 2020 only'],artifacts=[ref]))
        return 0
    def write_missing(slots,note):
        data=calculate(mode,rows,grid,targets,[m for m,_ in slots]) if slots else {}
        values={}
        for month,bucket in slots:
            note(month,bucket);final=out/f'period={month}'/'bucket=00';pending=final.with_name('bucket=00.pending');pending.mkdir()
            payload=data[month]
            if fault=='bad_number'and month=='202001':
                row=next(r for r in payload if r['status']=='FINITE');row['raw']+=1.0
            pp=ck.final_write(pending/'payload.json',{'rows':payload})
            if fault=='pause_compute'and env['index']==1 and month=='202002':
                ck.final_write(root/'READY_TO_PAUSE.json',dict(pid=os.getpid(),partial=str(pending)));time.sleep(45)
            pp['path']=str(final/'payload.json')
            ck.final_write(pending/'commit.json',dict(period=month,bucket=bucket,key_sha256=periods[month]['0'],payload=pp))
            pending.rename(final);values[month,bucket]=ck.document(final/'commit.json')[1]
            if fault=='transient'and env['index']==1:
                returncode=75
                raise BlockingIOError(returncode,'injected safe transient after committed real month')
        return values
    try:
        ck.produce(out,identity,env,validate,write_missing,bytes_cap=8<<20,reserve=8<<30)
    except BlockingIOError as e:
        if e.errno==75:return 75
        raise
    ck.final_write(root/f'COMPUTE_DETAIL_{env["index"]}.json',dict(seconds=time.perf_counter()-started,mode=mode,model_calls=0))
    return 0

if __name__=='__main__':raise SystemExit(main())
