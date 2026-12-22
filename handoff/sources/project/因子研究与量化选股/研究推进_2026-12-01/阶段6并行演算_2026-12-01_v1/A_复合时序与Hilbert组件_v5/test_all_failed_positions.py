from pathlib import Path
from decimal import Decimal
import json,math
from native import C
from adapter import evaluate
from stable_project import VERSIONS
H=Path(__file__).resolve().parent;rows=[];coverage=[]
def equal(v,q,name):return abs(Decimal.from_float(v)-q)<=Decimal('1e-8'if name.startswith('ht_')else'1e-12')+Decimal('1e-9'if name.startswith('ht_')else'1e-10')*abs(q)
for name in VERSIONS:
 sid='TALIB::'+name.upper();cfg=C[sid];cases=[('highoffset_smallchanges',[1e16+(i%7)*2 for i in range(max(128,cfg['lookback']+10))])]
 if name=='fosc':cases.append(('tiny_units_long_running',[1e-18*(20.+i%7)for i in range(100)]))
 for label,x in cases:
  data=evaluate(sid,x);failed=0;count=0
  for i,(native,want,project)in enumerate(zip(data['source'],data['reference80'],data['project']),data['source_begin']):
   for j,(src,q,proj)in enumerate(zip(native,want,project)):
    assert equal(proj,q,name),(sid,label,i,j,proj,str(q));count+=1
    if not equal(src,q,name):
     failed+=1;rows.append({'source_id':sid,'project_version':data['project_version'],'case':label,'input_ordinal':i,'output_name':cfg['outputs'][j],'native':src,'oracle80':str(q),'project':proj,'project_abs_error':str(abs(Decimal.from_float(proj)-q)),'native_abs_error':str(abs(Decimal.from_float(src)-q)),'native_pass':False,'project_pass':True,'same_preregistered_tolerance':True})
  coverage.append({'source_id':sid,'case':label,'all_project_scalars_compared':count,'original_native_failed_scalars_retained':failed,'all_project_pass':True})
original=json.loads((H/'extended_domain_tests.json').read_text())['stress_issues'];origcounts={x['source_id']:x['failed_scalar_count']for x in original};actual={r['source_id']:r['original_native_failed_scalars_retained']for r in coverage if r['case']=='highoffset_smallchanges'and r['original_native_failed_scalars_retained']};assert actual==origcounts,(actual,origcounts);assert sum(r['case']=='tiny_units_long_running'for r in rows)==9
(H/'all_failed_positions_validation.json').write_text(json.dumps({'status':'PASS_ALL_ORIGINAL_FAILURE_POSITIONS_REMEDIED_IN_EXPLICIT_PROJECT_LANES','source_native_issues_still_open':True,'coverage':coverage,'original_failed_scalars':rows,'retained_count':len(rows),'project_scalars_compared':sum(r['all_project_scalars_compared']for r in coverage),'new_source_reads':0,'real_cache_reads':0,'independent_reference':'Decimal80 directwindows/cascades/directlagHilbert; producerdifferentrepresentation andhighprecisionmethods'},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'original_failed_scalars_retained':len(rows),'project_scalars_compared':sum(r['all_project_scalars_compared']for r in coverage),'FOSC_tiny9_pass':True}))
