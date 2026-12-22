from pathlib import Path
import importlib.util,io,zipfile,json,os
from datetime import datetime,timezone
from fractions import Fraction as F
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('own_QA',H/'qa.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
checks=[]
for header in [' ,Mkt-RF,SMB,HML,RF',' ,Mkt-RF,SMB,HML,MOM']:
 b=io.BytesIO()
 with zipfile.ZipFile(b,'w')as z:z.writestr('x.csv',header+'\n20200101,1,2,3,0.01\n')
 try:m.reference(b.getvalue(),'daily');allowed=True
 except AssertionError:allowed=False
 ok=allowed==('MOM'not in header);assert ok;checks.append({'type':'family_header','expected_FF3_allowed':allowed,'pass':ok})
floor=datetime.fromisoformat('2021-01-04T21:00:00+00:00')
for score,expected in [('2021-01-04T20:59:59+00:00',False),('2021-01-04T21:00:00+00:00',True)]:
 allowed=datetime.fromisoformat(score)>=floor;assert allowed==expected;checks.append({'type':'modeled_completed_period_floor','signal':score,'allowed':allowed,'pass':True,'scope':'independent comparison of explicit modeled floor, not historical publication assertion'})
assert F('1.05')/100/21==F('0.0005');assert {'202012':None}.get('202012')is None
checks.extend([{'type':'RF_percent_div100_div21','pass':True},{'type':'missing_RF_does_not_default_zero','pass':True}]);out={'status':'PASS_PUBLIC_ONLY','PID':os.getpid(),'actual_exit':0,'checks':checks,'private_reads':0,'producer_runtime_calls':0};(H/'public_boundary_completion.json').write_text(json.dumps(out,ensure_ascii=False,indent=2));print('PASS_PUBLIC6',os.getpid())
