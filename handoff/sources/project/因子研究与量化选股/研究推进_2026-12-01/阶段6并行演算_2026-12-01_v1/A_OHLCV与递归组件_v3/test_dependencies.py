from pathlib import Path
from datetime import datetime,timezone,timedelta
import json,copy
from native import C
from dependencies import status,positions
H=Path(__file__).resolve().parent;score=datetime(2021,1,4,21,tzinfo=timezone.utc);checks=[]
for sid,c in C.items():
 n=max(40,c['container_bars']);base=[dict(open=10.,high=12.,low=9.,close=11.,volume=0.,field_issue_mask=0,source_observation_present=True,assumed_available_at=score)for _ in range(n)];assert status(c,base,score)=='VALID'
 for f,idxs in positions(c,n).items():
  i=idxs[0]
  for field,value in [(f,None),('source_observation_present',False),('assumed_available_at',score+timedelta(seconds=1)),('field_issue_mask',1023)]:
   rows=copy.deepcopy(base);rows[i][field]=value;assert status(c,rows,score)!='VALID';checks.append({'source_id':sid,'case':'required_leaf_reject','field':field,'position':i,'pass':True})
  non=set(range(n))-set(idxs)
  if non:
   rows=copy.deepcopy(base);i=min(non);rows[i][f]=None;assert status(c,rows,score)=='VALID';checks.append({'source_id':sid,'case':'nondependency_field_NULL_preserved','field':f,'position':i,'pass':True})
put={'status':'PASS_REQUIRED_LEAF_DOMAIN_CLOCK_MISSING','checks':checks,'count':len(checks),'real_input_reads':0,'zero_volume_not_zero_price':True};(H/'dependency_tests.json').write_text(json.dumps(put,indent=2)+'\n');print(len(checks),'dependency checks')
