"""Only domain compute/check commands. Scheduling/recovery belong to Snakemake."""
from pathlib import Path
import cProfile, hashlib, importlib.util, json, math, os, sys, time

H=Path(__file__).resolve().parent
spec=importlib.util.spec_from_file_location('wma_domain',H.parent/'自动模块验证_v1/worker.py')
domain=importlib.util.module_from_spec(spec);spec.loader.exec_module(domain)

def main():
    phase,part,mode,destination=sys.argv[1:5]
    destination=Path(destination);destination.parent.mkdir(parents=True,exist_ok=True)
    # Fault injection only tests native Snakemake handling, not a custom retry mechanism.
    root=destination.parent.parent
    if phase=='compute' and part=='2' and (root/'FAULT_ONCE').exists():
        (root/'FAULT_ONCE').rename(root/'FAULT_CONSUMED')
        destination.write_text('incomplete deliberately interrupted output\n')
        (root/'INTERRUPTION_READY.json').write_text(json.dumps({'pid':os.getpid(),'output':str(destination)}))
        time.sleep(45)
    started=time.perf_counter();rows,grid,targets=domain.read_input()
    months=[f'2020{m:02}'for m in range((int(part)-1)*3+1,int(part)*3+1)]
    keys=[(month,key)for month in months for key in targets[month]]
    if phase=='compute':
        profiler=cProfile.Profile() if (root/'PROFILE').exists() else None
        if profiler:profiler.enable()
        values=domain.calculate(mode,rows,grid,targets,months)
        if profiler:profiler.disable();profiler.dump_stats(str(root/f'profile_{mode}_{part}.prof'))
        result={'part':part,'input_sha256':domain.PACKET_SHA,'rows':[r for m in months for r in values[m]]}
        if (root/'CORRUPT').exists()and part=='1':
            next(r for r in result['rows']if r['status']=='FINITE')['raw']+=1.
    elif phase=='check':
        payload=Path(sys.argv[5]);data=json.loads(payload.read_text())
        assert data['input_sha256']==domain.PACKET_SHA and data['part']==part
        assert len(data['rows'])==len(keys)
        states={};finite=0
        for row,(month,(sid,i))in zip(data['rows'],keys):
            state,value=domain.expected(sid,i,grid)
            assert (row['native_security_id'],row['source_id'],row['session_date'],row['origin'],row['period'],row['input_sha256'])==(
                sid,'TALIB::WMA',str(grid[sid][i]['session_date'].date()),'REAL',30,domain.PACKET_SHA)
            assert row['dependency_grid_indices']==list(range(i-29,i+1))
            assert row['signal_available_at']==grid[sid][i]['calendar_assumed_available_at'].isoformat()
            assert row['latest_input_available_at']is None or row['latest_input_available_at']<=row['signal_available_at']
            assert row['status']==state and ((row['raw']is None and value is None)or
                (type(row['raw'])is float and value is not None and math.isclose(row['raw'],value,abs_tol=1e-12,rel_tol=1e-10))),('INDEPENDENT_CHECK_FAILED',sid,i)
            states[state]=states.get(state,0)+1;finite+=state=='FINITE'
        result={'status':'passed','keys':len(keys),'finite_numeric_cases':finite,'states':states,
                'full_structure':True,'all_keys_in_this_module_independently_compared':True,
                'input_sha256':domain.PACKET_SHA,'payload_sha256':hashlib.sha256(payload.read_bytes()).hexdigest(),
                'atol':1e-12,'rtol':1e-10,'efficacy':False}
    else:raise ValueError(phase)
    destination.write_text(json.dumps(result,ensure_ascii=False,sort_keys=True)+'\n')
    (root/'events.jsonl').open('a').write(json.dumps({'phase':phase,'part':part,'mode':mode,'pid':os.getpid(),
                    'seconds':time.perf_counter()-started,'output':str(destination)})+'\n')

if __name__=='__main__':main()
