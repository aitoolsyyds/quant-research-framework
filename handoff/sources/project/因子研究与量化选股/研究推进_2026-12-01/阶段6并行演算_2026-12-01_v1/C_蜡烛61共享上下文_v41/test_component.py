"""Only fresh analytic candles plus public-source literal boundary expectations."""
from pathlib import Path
from copy import deepcopy
import argparse,json,os,time,resource,math
import component as c
from fixtures import columns,packet,engulf,confirmation
CHECKS=[]
def check(label,b):
 if not b:raise AssertionError(label)
 CHECKS.append(label)
def reject(label,fn):
 try:fn()
 except(ValueError,KeyError):check(label,True);return
 raise AssertionError('NOT_REJECTED:'+label)
def run(sid,d):return c.calculate(c.request(sid),d)['rows'][0]
def main():
 ap=argparse.ArgumentParser();ap.add_argument('--output-dir',required=True);args=ap.parse_args();out=Path(args.output_dir);out.mkdir(parents=True,exist_ok=False)
 start=time.monotonic();base=packet(columns());results={};literal=[]
 print(json.dumps({'stage':'START','PID':os.getpid(),'sources':61,'fresh_artificial_only':True}),flush=True)
 for sid in c.frozen.ROUTES:
  r=run(sid,base);results[sid]=r
  check('valid_integer_call:'+sid,r['status']=='VALID'and r['scalar_kind']=='integer'and type(r['raw'])is int)
 check('exact61',len(results)==61)
 # A different call order cannot change compiled default settings or cached context.
 for sid in reversed(list(c.frozen.ROUTES)):
  check('reverse_order_identical:'+sid,run(sid,base)==results[sid])
 for equal,bear,expected in[(False,False,100),(True,False,80),(False,True,-100)]:
  dto=packet(engulf(equal,bear));r=run('TALIB::CDLENGULFING',dto);check('literal_engulf:'+str(expected),r['raw']==expected);literal.append({'case':'strict_or_touch_engulf','expected_literal':expected,'row':r})
 # Default BodyDoji=0.1*prior10 high-low range. Exact range10 => threshold1.
 a={'open':[50.]*11,'close':[54.]*10+[51.],'high':[56.]*11,'low':[46.]*11};dto=packet(a)
 for f in ['high','low']:dto['rows'][-1]['fields'][f]['state']='UNKNOWN'
 r=run('TALIB::CDLDOJI',dto);check('doji_boundary_prior_history_excludes_current_HL',r['raw']==100 and r['status']=='VALID');literal.append({'case':'doji_body1_threshold1_current_HL_unneeded','expected_literal':100,'row':r})
 rick=deepcopy(a);rick['open'][-1]=51.;rick['close'][-1]=51.5;rr=run('TALIB::CDLRICKSHAWMAN',packet(rick));check('rickshaw_explicit_project_positive_literal',rr['raw']==100);literal.append({'case':'fresh_rickshaw_body_and_center_predicates','expected_literal':100,'row':rr})
 a['close'][-1]=math.nextafter(51.,math.inf);check('doji_nextafter_above_threshold',run('TALIB::CDLDOJI',packet(a))['raw']==0)
 for mod,sid in[(False,'TALIB::CDLHIKKAKE'),(True,'TALIB::CDLHIKKAKEMOD')]:
  for confirm,expected in[(True,200),(False,0)]:
   dto=packet(confirmation(mod,confirm));r=run(sid,dto);check('confirmation_or_touch:'+sid+str(expected),r['raw']==expected);literal.append({'case':'confirmation_cross'if confirm else'confirmation_touch','expected_literal':expected,'row':r})
  # O is not read by the state function; unknown O must not veto H/L/C state.
  dto=packet(confirmation(mod,True))
  for row in dto['rows']:row['fields']['open']['state']='UNKNOWN'
  check('unused_open_does_not_veto:'+sid,run(sid,dto)['raw']==200)
 # Required fields: unknown and explicit source NULL remain different states.
 for sid in['TALIB::CDLENGULFING','TALIB::CDLHAMMER']:
  dto=deepcopy(base);field=c.DEPS[sid]['actual_fields'][0];dto['rows'][-1]['fields'][field]['state']='UNKNOWN';r=run(sid,dto)
  check('UNKNOWN_HELD_integer:'+sid,r['status']=='HELD'and r['raw']is None and r['scalar_kind']=='integer')
  dto=deepcopy(base)
  for row in dto['rows']:
   for cell in row['fields'].values():cell['state']='SOURCE_NULL';cell['value']=None
  r=run(sid,dto);check('SOURCE_NULL_integer:'+sid,r['status']=='NULL'and r['raw']is None and r['scalar_kind']=='integer')
  dto=deepcopy(base);dto['schedules'][0].update(index=0,period_id=base['calendar'][0]['date'][:7].replace('-',''),signal_at=base['calendar'][0]['ready_at']);r=run(sid,dto)
  check('short_prefix_integer_NULL:'+sid,r['status']=='NULL'and r['raw']is None and r['scalar_kind']=='integer')
 dto=deepcopy(base);dto['rows'][-1]['fields']['close']['unit']='USD_millions';check('wrong_unit_local_HELD',run('TALIB::CDLENGULFING',dto)['status']=='HELD')
 dto=deepcopy(base);dto['rows'][-1]['fields']['close']['available_at']='2099-01-01T00:00:00Z';check('future_clock_HELD',run('TALIB::CDLENGULFING',dto)['status']=='HELD')
 dto=deepcopy(base)
 for row in dto['rows']:row['fields']['volume']={'value':None,'state':'UNKNOWN','source_field':'stocks.volume','unit':'UNKNOWN','available_at':None,'locator':'ARTIFICIAL:UNNEEDED_VOLUME'}
 check('unnecessary_volume_not_rejected',run('TALIB::CDLENGULFING',dto)['status']=='VALID')
 req=c.request('TALIB::CDLDOJI');req['candle_settings']={'BodyDoji_factor':9};reject('unregistered_setting_not_silently_applied',lambda:c.calculate(req,base))
 req=c.request('TALIB::CDLABANDONEDBABY');req['parameters']['optInPenetration']=.7;reject('parameter_change_not_default',lambda:c.calculate(req,base))
 dto=deepcopy(base);dto['origin']='REAL';reject('REAL_refused',lambda:run('TALIB::CDLHAMMER',dto))
 check('unknown_material_skipped_no_open',c.public_metadata('dependency_windows')is None)
 result={'engineering_status':'PASS_61_FRESH_ARTIFICIAL_SUPPLIED_ADAPTER','overall_task_status':'ISSUES_OLD_REAL_READ_SCOPE_INCIDENT_RETAINED','PID':os.getpid(),'seconds':time.monotonic()-start,'RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'checks':CHECKS,'count':len(CHECKS),'source_count':61,'baseline_rows':61,'literal_cases':len(literal),'new_test_execution_real_body_reads':0,'whole_task_old_real_IO':{'files':1,'bytes':1324114},'incidental_real_values_used':False,'new_raw_original_reads':0,'effects':0,'new_coverage':0,'warning':'Cannot claim whole-task old-real0. Formal risk review remains controller-owned.'}
 (out/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(out/'artificial_outputs.json').write_text(json.dumps({'baseline':results,'literal':literal},ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k!='checks'},ensure_ascii=False),flush=True)
if __name__=='__main__':main()
