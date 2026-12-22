"""Three declared integer components; artificial type expectations and unchanged fields."""
from pathlib import Path
from datetime import datetime,timedelta,timezone
from copy import deepcopy
import sys,importlib.util,json,os,time,resource,argparse
H=Path(__file__).resolve().parent
import component as patch
s=importlib.util.spec_from_file_location('_unmodified_c39_for_type_regression',patch.BASE/'component.py');old=importlib.util.module_from_spec(s);s.loader.exec_module(old)
CHECKS=[]
def check(label,condition):
 if not condition:raise AssertionError(label)
 CHECKS.append(label)
def fixture(mode):
 cal=[];rows=[];p='ARTIFICIAL:TYPE_NEW'
 for i in range(40):
  d=datetime(2013,1,1,20,tzinfo=timezone.utc)+timedelta(days=i)
  cal.append({'date':d.date().isoformat(),'close_at':d.isoformat(),'ready_at':(d+timedelta(days=1)).isoformat()})
  values={'high':100+i*.2+i%5,'low':96+i*.2-i%3,'close':98+i*.2+i%7*.1}
  if mode=='zero':values={f:100. for f in values}
  if mode=='pivot':values={'high':120. if i==37 else 100.,'low':80. if i==37 else 90.,'close':95.}
  rows.append({'security_id':p,'index':i,'observed':True,'fields':{f:{'value':float(v),'state':'VALID','source_field':'stocks.'+f,'unit':old.UNITS[f],'available_at':cal[i]['ready_at'],'locator':f'ARTIFICIAL:TYPE:{f}:{i}'}for f,v in values.items()}})
 dto={'origin':'ARTIFICIAL','snapshot':'ARTIFICIAL_TYPE_NEW','calendar_id':'ARTIFICIAL_TYPE_LOGICAL','ids':[p],'calendar':cal,'rows':rows,'schedules':[{'period_id':cal[-1]['date'][:7].replace('-',''),'index':39,'signal_at':cal[-1]['ready_at'],'output_ids':[p]}]}
 if mode=='held':dto['rows'][-1]['fields']['high']['state']='UNKNOWN'
 if mode=='null':dto['schedules']=[dict(dto['schedules'][0],index=1,period_id=cal[1]['date'][:7].replace('-',''),signal_at=cal[1]['ready_at'])]
 return dto

def main():
 ap=argparse.ArgumentParser();ap.add_argument('--output-dir',required=True);args=ap.parse_args();out=Path(args.output_dir);out.mkdir(parents=True,exist_ok=False)
 start=time.monotonic();evidence=[];old_drift=[];differences=[]
 # Independent explicit expectations: source int* outputs, not value inference.
 EXPECTED={('TALIB::FRACTAL','outSwingHigh'):'integer',('TALIB::FRACTAL','outSwingLow'):'integer',('TALIB::SQZMOM','outSqueeze'):'integer',('TALIB::SQZMOM','outMomentum'):'float64'}
 for mode in ['finite','zero','pivot','null','held']:
  dto=fixture(mode)
  for sid in ['TALIB::FRACTAL','TALIB::SQZMOM']:
   before=old.calculate(old.request(sid),dto)['rows'];after=patch.calculate(patch.request(sid),dto)['rows']
   check(mode+sid+':all_components',len(before)==len(after)==2)
   for a,b in zip(before,after):
    comp=b['component_id'];key=sid,comp
    changed=[k for k in a if k!='scalar_kind'and a[k]!=b[k]]
    if changed:differences.append({'case':mode,'key':key,'changed_fields':changed})
    check(mode+sid+comp+':all_non_type_fields_identical',not changed and set(a)==set(b))
    check(mode+sid+comp+':declared_kind',b['scalar_kind']==EXPECTED[key])
    if mode in ['null','held']:
     check(mode+sid+comp+':null_retained',b['raw']is None and b['status']==('NULL'if mode=='null'else'HELD'))
     if EXPECTED[key]=='integer':
      check(mode+sid+comp+':old_drift_reproduced',a['scalar_kind']=='float64');old_drift.append({'case':mode,'source_id':sid,'component':comp,'old_kind':a['scalar_kind'],'new_kind':b['scalar_kind']})
    elif EXPECTED[key]=='integer':check(mode+sid+comp+':finite_raw_stays_integer',type(b['raw'])is int and b['status']=='VALID')
    if mode=='zero':check(sid+comp+':literal_zero',b['raw']==0 and b['status']=='VALID')
    if mode=='pivot'and sid=='TALIB::FRACTAL':check(comp+':literal_strict_pivot100',b['raw']==100)
    evidence.append({'case':mode,'before':a,'after':b})
 check('exactly_three_integer_type_bindings',len(patch.DECLARED_KINDS)==3)
 # No mutation of caller input or requests, and float component unchanged on NULL.
 dto=fixture('held');saved=deepcopy(dto);req=patch.request('TALIB::SQZMOM');saved_req=deepcopy(req);patch.calculate(req,dto)
 check('caller_objects_unchanged',dto==saved and req==saved_req)
 result={'status':'PASS_THREE_DECLARED_INTEGER_COMPONENTS_ARTIFICIAL_ONLY','checks':CHECKS,'count':len(CHECKS),'PID':os.getpid(),'seconds':time.monotonic()-start,'RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'comparisons':len(evidence),'old_drift_reproduced':old_drift,'non_type_differences':differences,'source_algorithms_changed':False,'source_parameters_changed':False,'NULL_filled_to_zero':False,'original_or_real_or_old_trace_Beta_body_reads':0,'new_factor_coverage':0,'effectiveness':0}
 (out/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(out/'type_evidence.json').write_text(json.dumps(evidence,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k not in['checks','old_drift_reproduced']},ensure_ascii=False),flush=True)
if __name__=='__main__':main()
