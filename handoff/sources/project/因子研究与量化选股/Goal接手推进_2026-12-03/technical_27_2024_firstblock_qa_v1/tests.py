"""Original visitor passthrough/duplicates; metadata only, no actual producer reads."""
from pathlib import Path
from types import SimpleNamespace
import json,os,sys
import qa

def main():
 for p in qa.HERE.glob('*.py'):compile(p.read_text(),str(p),'exec')
 plan=json.loads((qa.HERE/'PLAN.json').read_text());need=qa.need;found=set();key=tuple(plan['sample_keys'][0]);want={'fixture':'independent expected'};ordered=[['fixture']];tol={'abs':1e-12,'rel':1e-12};calls=[];checker=SimpleNamespace(check_result_certificate=lambda *a:None)
 def compare(row,want_,ordered_,*,tol,check_stc):
  need(want_ is want and ordered_ is ordered and tol=={'abs':1e-12,'rel':1e-12}and check_stc is checker.check_result_certificate,'ORIGINAL_COMPARISON_ARGUMENTS_UNCHANGED');calls.append(tuple(row[k]for k in ['period_id','security_id','source_id','component_id']))
 entry=SimpleNamespace(__file__=str(qa.PIPE/'technical_adapter/price265_full_native_adapter_v1/entry.py'),need=qa.need,PRODUCER=SimpleNamespace(KEY=('period_id','security_id','source_id','component_id')),MATCH=SimpleNamespace(probe=SimpleNamespace(CHECK=SimpleNamespace(compare_sample=compare))))
 visitor,digest=qa.original_visit(entry,{key:want},{key:ordered},{'tolerance':tol},checker,found)
 row=dict(zip(entry.PRODUCER.KEY,key));row.update(actual_available_at=None,actual_published_at=None);visitor(row)
 need(found=={key}and calls==[key],'ORIGINAL_SAMPLE_COUNT_AND_PASSTHROUGH')
 try:visitor(row)
 except ValueError:pass
 else:raise AssertionError('DUPLICATE_ORIGINAL_SAMPLE_NOT_REJECTED')
 no_sample=row|dict(source_id='TEST:OUTSIDE_ORIGINAL_GOLD');visitor(no_sample);need(found=={key}and calls==[key],'NO_POSTHOC_EXTRA_SAMPLE')
 try:visitor(no_sample|dict(actual_available_at='2024-12-31T00:00:00+00:00'))
 except ValueError:pass
 else:raise AssertionError('ACTUAL_UNKNOWN_CLOCK_NOT_PRESERVED')
 # Refuse missing terminal or unsuccessful producer evidence without opening live artifacts.
 old_doc=qa.doc
 try:
  def absent(path):raise FileNotFoundError('ARTIFICIAL_MISSING_PRODUCER_TERMINAL')
  qa.doc=absent
  try:qa.producer_chain()
  except FileNotFoundError:pass
  else:raise AssertionError('MISSING_PRODUCER_EVIDENCE_ACCEPTED')
  fake_launch={'pid':1,'identity':[1,'fixture']};fake_exit={'pid':1,'identity':[1,'fixture'],'source':'OWN_SUBPROCESS_WAIT','native_exit':-15,'reason':'CAP'}
  qa.doc=lambda path:fake_launch if Path(path).name=='compute.launch.json' else fake_exit if Path(path).name=='compute.exit.json' else {'pid':1}
  try:qa.producer_chain()
  except ValueError:pass
  else:raise AssertionError('FAILED_PRODUCER_ACCEPTED')
 finally:qa.doc=old_doc
 def prohibit(event,args):
  if event=='open'and isinstance(args[0],(str,bytes,os.PathLike))and Path(os.fsdecode(args[0])).name=='dependency_windows.json':raise AssertionError('PROHIBITED_SOURCE_OPEN')
 sys.addaudithook(prohibit)
 real=qa.metadata_dependencies();need(real[-1]['runtime_plan_equal']and real[-1]['runtime_not_called'],'ACTUAL_RUNTIME_CATALOG_MATCH')
 print(json.dumps(dict(status='PASS_ORIGINAL_VISITOR_AND_REAL_DEPENDENCIES_METADATA_ONLY',checks=8,actual_factor_rows_read=0,numeric_QA_run=False,visitor_ast_sha256=digest,original_sample_coverage=len(plan['sample_keys']))))
if __name__=='__main__':main()
