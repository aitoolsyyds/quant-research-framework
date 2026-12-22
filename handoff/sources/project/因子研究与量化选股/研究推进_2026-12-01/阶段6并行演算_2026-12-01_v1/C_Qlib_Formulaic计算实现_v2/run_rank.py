from pathlib import Path
import sys,json,os,datetime,traceback,resource
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent
from real_rank import prepare_real,calculate_real
prepare_real() # bindings/accepted inputs/budget before unique run directory or value read
run=H/'runs/rank5_fixed3_202012_v2'
run.mkdir(parents=True,exist_ok=False)
log=(run/'run.log').open('a',buffering=1)
def event(d):
 text=json.dumps(d,ensure_ascii=False,allow_nan=False,default=str);print(text,flush=True);log.write(text+'\n')
start={'stage':'START','at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'pid':os.getpid(),'argv':sys.argv,'run_id':run.name,'source':'QLIB::RANK','variant':'RANK5','origin':'REAL','new_stock_source_reads':0}
(run/'started.json').write_text(json.dumps(start,ensure_ascii=False,indent=2)+'\n');event(start)
try:
 result=calculate_real()
 if result['peak_bytes']>512*1024**2:raise MemoryError('ACTUAL_TOTAL_RSS_BUDGET_EXCEEDED')
 for x in result['outputs']:event({'stage':'REAL_RANK5_VALUE',**x})
 (run/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
 event({'stage':'COMPLETE','rows':len(result['outputs']),'oracle_diffs':result['oracle'],'baseline_bytes':result['baseline_peak_after_calculator_bytes'],'peak_bytes':result['peak_bytes'],'increment_bytes':result['peak_increment_bytes']})
 (run/'exit.json').write_text(json.dumps({'actual_exit':0,'at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'pid':os.getpid()})+'\n')
except BaseException as e:
 (run/'failure.txt').write_text(traceback.format_exc());event({'stage':'FAILED','error':repr(e)})
 (run/'exit.json').write_text(json.dumps({'actual_exit':1,'error':repr(e),'pid':os.getpid()})+'\n');raise
finally:log.close()
