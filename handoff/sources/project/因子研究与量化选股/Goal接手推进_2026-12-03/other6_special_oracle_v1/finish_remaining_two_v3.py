from pathlib import Path
import importlib.util,json,sqlite3,sys
HERE=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_native_four_helpers',HERE/'finish_four_production_v2.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
def main():
 for task in ['other39-daily6.30.2024','other39-daily6.30.2025']:
  m.run(task,'bind_production_v3',[m.PYTHON,'-B',str(m.PREP/'build_special_production_v1.py'),task]);b,y=task.split('.')[-2:];dest=m.BASE/('other6_native_'+b+'_'+y+'_v1');argv=[m.PYTHON,'-B','-u',str(m.PIPE/'scheduler_v2/pipeline.py'),'--config',str(dest/'config.json'),'--policy',str(dest/'policy.json')];m.run(task,'compile_v3',argv+['plan']);m.run(task,'scheduler_v3',argv+['run']);c=sqlite3.connect((dest/'state/pipeline.sqlite3').as_uri()+'?mode=ro',uri=True);assert c.execute('select state from tasks').fetchall()==[('passed',)];c.close();m.run(task,'make_post_v3',[m.PYTHON,'-B',str(HERE/'make_special_post.py'),task]);m.run(task,'formal_post_v3',[m.PYTHON,'-B',str(dest/'post_typed_v3.py')]);m.run(task,'formal_duplicate_v3',[m.PYTHON,'-B',str(dest/'post_typed_v3.py')])
 receipts=[]
 for task in ['other39-daily6.27.2024','other39-daily6.27.2025','other39-daily6.30.2024','other39-daily6.30.2025']:
  b,y=task.split('.')[-2:];p=m.BASE/('other6_native_'+b+'_'+y+'_v1');r=json.loads((p/'ROOT_ACCEPTANCE.json').read_bytes());assert r['samples']==84;receipts.append(m.pin(p/'ROOT_ACCEPTANCE.json'))
 m.save(HERE/'FOUR_PRODUCTION_TERMINAL.json',dict(status='ALL_FOUR_SPECIAL_BUCKET_YEAR_NATIVE_COMPUTE_CHECK_AND_POST_PASSED',samples=336,acceptance=receipts,all_keys_independent_arithmetic=False,efficacy_authorized=False,effects=False))
if __name__=='__main__':
 try:main()
 except BaseException as e:m.save(HERE/'TWO_PRODUCTION_FAILURE_v3.json',dict(exception=repr(e),effects=False));raise
