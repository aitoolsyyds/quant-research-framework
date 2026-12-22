"""Only invented public wire rows, never reads old results or actual inputs."""
from pathlib import Path
import types,json,os,sys,resource,copy
from decimal import Decimal
from adapters import history_old,beta_old,HISTORY_UNITS,BETA_UNIT
H=Path(__file__).resolve().parent;P=H.parent/'C_统一REAL结果对照_v51/compare_only.py'
core=types.ModuleType('core');exec(compile(P.read_bytes(),str(P),'exec'),core.__dict__)
def main():
 names=[]
 def ok(n,b):assert b,n;names.append(n)
 def bad(n,fn):
  try:fn()
  except (ValueError,KeyError,TypeError):names.append(n);return
  raise AssertionError(n)
 sid='OSAP:2026.10:MeanRankRevGrowth'
 r=dict(source_id=sid,source_version='PUBLIC_SOURCE_FIXTURE',project_version='PROJECT_FIXTURE',parameters={},components=['raw_value'],kind='decimal80_text')
 h=dict(source_id=sid,security_id='SHARADAR:123',period_id='202012',origin='REAL',raw_decimal80_text='0.123456789012345678901234567890123456789012345678901',value_status='FINITE',reason='',signal_available_at='2021-01-04T21:00:00Z',latest_input_available_at='2020-12-31T21:00:00Z')
 out=history_old(h,r,core)
 ok('decimal_exact_not_float',out['raw']==Decimal(h['raw_decimal80_text'])and type(out['raw'])is Decimal)
 ok('missing_wire_metadata_explicit',set(out['projection_proof']['metadata_bound_not_wire_observed'])=={'source_version','project_version','parameters','raw_kind','component_id','unit_basis'})
 ok('unit_distinct_and_empty_reason',out['unit_basis']==HISTORY_UNITS[sid]and out['reason']==[])
 ok('nullable_reason_emission_equivalence',history_old(dict(h,reason=None),r,core)['reason']==[])
 bad('float_not_decimal_text',lambda:history_old(dict(h,raw_decimal80_text=0.123),r,core))
 bad('wrong_period',lambda:history_old(dict(h,period_id='202101'),r,core))
 bad('wrong_origin',lambda:history_old(dict(h,origin='ARTIFICIAL'),r,core))
 bad('missing_finite_clock',lambda:history_old(dict(h,latest_input_available_at=None),r,core))
 null=history_old(dict(h,raw_decimal80_text=None,value_status='SOURCE_NULL',reason='NO_CARRIER'),r,core);ok('history_null_preserved',null['raw']is None and null['state']=='SOURCE_NULL')
 held=history_old(dict(h,raw_decimal80_text=None,value_status='HELD',reason='KNOWN_HELD'),r,core);ok('held_not_null',held['state']=='HELD')
 bid='OSAP:2026.10:BetaTailRisk';br=dict(source_id=bid,source_version='PUBLIC_SOURCE_FIXTURE',project_version='BETA_PROJECT_FIXTURE',parameters={},components=['value'],kind='float64')
 b=dict(source_id=bid,source_version='PUBLIC_SOURCE_FIXTURE',project_version='BETA_PROJECT_FIXTURE',security_id='SHARADAR:123',permaticker=123,origin='REAL',period='202012',unit=BETA_UNIT,value=-0.125,status='FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT',signal_available_at='2021-01-04T21:00:00Z',latest_required_assumed_at='2020-12-31T21:00:00Z')
 bo=beta_old(b,br,core);ok('beta_float_hex',type(bo['raw'])is float and bo['raw'].hex()==(-0.125).hex())
 bn=beta_old(dict(b,value=None,status='NATIVE_LT72_VALID_PAIRS',latest_required_assumed_at=None),br,core);ok('LT72_null_not_zero',bn['raw']is None and bn['state']=='SOURCE_NULL')
 bad('beta_native_conflict',lambda:beta_old(dict(b,permaticker=124),br,core))
 bad('unknown_finite_state',lambda:beta_old(dict(b,status='FINITE_UNKNOWN_PLUGIN'),br,core))
 bad('RF_unit_not_fallback',lambda:beta_old(dict(b,unit='DECIMAL_RF'),br,core))
 bad('fraction_not_float',lambda:beta_old(dict(b,value=core.Fraction(1,8)),br,core))
 nr=dict(bo,raw_value=bo['raw'],reason_codes=bo['reason']);normalized=core.normalize_new(nr)
 ok('new_float_type_match',core.compare_rows([bo],[normalized])['status']=='MATCH')
 changed=dict(normalized,raw=0.125);ok('float_diff_no_epsilon',core.compare_rows([bo],[changed])['counts']=={'TOLERANCE_UNBOUND':1})
 wrongunit=dict(normalized,unit_basis='GENERIC');ok('unit_mismatch_report',core.compare_rows([bo],[wrongunit])['status']=='DIFFERENCES')
 v={'status':'PASS_PUBLIC_PREPARATION_ONLY','checks':len(names),'names':names,'pid':os.getpid(),'native_exit':0,'old_results_body_reads':0,'uncommitted_parts_reads':0,'mathematical_kernels':0,'rss_peak_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024),'fixture_note':'Invented artificial values with REAL schema labels only; no actual REAL calculation'}
 (H/'public_test_result.json').write_text(json.dumps(v,ensure_ascii=False,indent=2)+'\n');print(json.dumps(v,ensure_ascii=False),flush=True)
if __name__=='__main__':main()
