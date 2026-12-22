"""Additional actual adapter/facade negatives. Public metadata/toy rows only."""
from copy import deepcopy
from types import SimpleNamespace

def run(api,adapters,support,CAT,Factory,ck,save):
 result=[]
 for bid in CAT['batches']:
  state=adapters.state(bid,'FINITE_UNKNOWN_PLUGIN',1.)
  ck('actual_state_map_unknown:'+bid,state=='HELD',state)
  result.append(dict(batch=bid,case='UNKNOWN_FINITE_STATE',state=state))
 # Actual Beta facade gate, outerREAL metadata only, invalidARTIFICIAL proof.
 # No realdata retag, no beta_window call can legally occur.
 called=[]
 class NoBetaMath:
  def beta_window(self,*a,**kw):called.append(True);raise AssertionError('MUST_REJECT_BEFORE_BETA_MATH')
 import beta_facade
 objects=dict(module=NoBetaMath(),_d46_input_origin='REAL',reference_proof={'origin':'ARTIFICIAL','source_manifest':'PUBLIC_INVALID_TEST_PROOF'})
 try:beta_facade.calculate('OSAP:2026.10:BetaTailRisk',objects,['SHARADAR:90001'],'202012','2021-01-04T21:00:00+00:00','REAL');rejected=False
 except ValueError as error:rejected=str(error)=='REFERENCE_OR_PREPARED_ORIGIN_MISMATCH'
 ck('actual_beta_ARTIFICIALproof_rejected',rejected and not called);result.append(dict(case='BETA_ARTIFICIAL_PROOF',rejected=rejected,beta_window_calls=len(called),REAL_payload_values=0))
 # Actual family AGE adapter and dispatcher, generated nativeFINITE records lackingclock.
 bid='AGEFAM2';ids=['SHARADAR:90001'];payload=dict(data_origin='ARTIFICIAL_SYNTHETIC',synthetic_test_only=True,kind='NATIVE_MISSING_CLOCK_BOUNDARY')
 h=api.header(bid,ids,origin='ARTIFICIAL_SYNTHETIC',input_hash=support.digest(payload),reference_manifest='PUBLIC_DECLARED_SINGLETON');m=api.scope({bid:h});fac=Factory(m,{bid:payload});prepare=fac.prepare;compute_calls=[]
 with support.isolated():module=support.module('_C50_AGE_CLOCK_NEGATIVE',support.BASE/'A_REAL月龄FAMBeta三项接入_v46/real_context.py')
 def compute(*args):
  compute_calls.append(True);out=[]
  for source,status in [('OSAP:2026.10:FirmAge','FINITE_VENDOR_OBSERVED_MONTH_COUNT'),('OSAP:2026.10:FirmAgeMom','FINITE_PROJECT_MOMENTUM')]:
   q=api.request(source,m);out.append([dict(permaticker=90001,value=24 if source.endswith(':FirmAge')else .25,status=status,version=q['project_version'],source_id=source,source_version=q['source_version'],origin='REAL',published_at=None,available_at=None)])
  return tuple(out)
 module.compute=compute
 def make(bid):
  o=prepare(bid);o.update(module=module,rows=[],targets=[90001],month='2020-12',clock=api.clock(m['signal_available_at']),qualification_locator='PUBLIC_BOUNDARY_ONLY');return o
 fac.prepare=make
 qs=[api.request(s,m)for s in CAT['sets']['sets']['AGEFAM2']];rows,receipt=api.calculate_real(qs,fac,m)
 ck('actual_agefam_missingclock_not_FINITE',len(rows)==2 and all(r['state']=='HELD'and r['raw_value']is None and r['latest_input_available_at']is None for r in rows),rows)
 ck('actual_agefam_no_signal_clock_fallback',all(r['native_state']=='HELD_MISSING_REQUIRED_AGEFAM_CLOCK'for r in rows),rows)
 ck('actual_agefam_shared_compute_once',len(compute_calls)==1 and fac.prepares=={bid:1})
 result.append(dict(case='ACTUAL_AGE_ADAPTER_CLOCK_NEGATIVE',rows=rows,receipt=receipt,fixture='Synthetic compute return injection tests adapter boundary only, not age/fam maths.'))
 save('actual_boundary_result.json',result)
