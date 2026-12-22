from pathlib import Path
from datetime import datetime,timedelta,timezone
from copy import deepcopy
import json,importlib.util,sys,os
H=Path(__file__).resolve().parent;C=H.parent/'C_有限窗口135共享上下文_v39';s=importlib.util.spec_from_file_location('_B23_TYPE_ONLY',C/'component.py');m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m)
cal=[];rows=[];p='ARTIFICIAL:TYPE_NEW'
for i in range(40):
 d=datetime(2013,1,1,20,tzinfo=timezone.utc)+timedelta(days=i);cal.append(dict(date=d.date().isoformat(),close_at=d.isoformat(),ready_at=(d+timedelta(days=1)).isoformat()))
 vals=dict(high=100+i*.2+(i%5),low=96+i*.2-(i%3),close=98+i*.2+(i%7)*.1)
 rows.append(dict(security_id=p,index=i,observed=True,fields={f:dict(value=float(v),state='VALID',source_field='stocks.'+f,unit=m.UNITS[f],available_at=cal[i]['ready_at'],locator=f'ARTIFICIAL:TYPE:{f}:{i}')for f,v in vals.items()}))
dto=dict(origin='ARTIFICIAL',snapshot='ARTIFICIAL_TYPE_NEW',calendar_id='ARTIFICIAL_TYPE_LOGICAL',ids=[p],calendar=cal,rows=rows,schedules=[dict(period_id=cal[-1]['date'][:7].replace('-',''),index=39,signal_at=cal[-1]['ready_at'],output_ids=[p])]);evidence=[]
for sid in ['TALIB::FRACTAL','TALIB::SQZMOM']:
 valid=m.calculate(m.request(sid),dto)['rows'];bad=deepcopy(dto);bad['rows'][-1]['fields']['high']['state']='UNKNOWN';held=m.calculate(m.request(sid),bad)['rows'];short=deepcopy(dto);short['schedules']=[dict(short['schedules'][0],index=1,period_id=cal[1]['date'][:7].replace('-',''),signal_at=cal[1]['ready_at'])];null=m.calculate(m.request(sid),short)['rows'];declared=dict(zip(m.ROUTES[sid]['source_entry']['outputs'],m.ROUTES[sid]['source_entry']['output_types']))
 for component,typ in declared.items():
  if typ!='int':continue
  r=next(r for r in valid if r['component_id']==component);a=next(r for r in held if r['component_id']==component);b=next(r for r in null if r['component_id']==component);assert r['scalar_kind']=='integer'and a['scalar_kind']=='float64'and b['scalar_kind']=='float64'
  evidence.append(dict(source_id=sid,component=component,declared_source_type=typ,valid=r,UNKNOWN_HELD=a,short_history_NULL=b))
result=dict(status='CONFIRMED_ADAPTER_DECLARED_INTEGER_NULL_TYPE_DRIFT',PID=os.getpid(),exit_code=0,issues=len(evidence),evidence=evidence,math_source_changed=False,REAL_reads=0,effects=0)
p=H/'declared_type_issue.json';assert not p.exists();p.write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('CONFIRMED_DECLARED_INT_DRIFT',len(evidence))
