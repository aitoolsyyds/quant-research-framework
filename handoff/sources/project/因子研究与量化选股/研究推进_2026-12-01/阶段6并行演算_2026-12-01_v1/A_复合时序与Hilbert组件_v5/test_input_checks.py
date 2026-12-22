from pathlib import Path
from datetime import datetime,timezone,timedelta
import json,copy
from native import C
from input_checks import status
H=Path(__file__).resolve().parent;score=datetime(2021,1,4,21,tzinfo=timezone.utc);checks=[]
for sid,c in C.items():
 n=max(100,c['container_bars'])if c['kind']=='STRICT_PREFIX_STATE'else c['container_bars'];rows=[{'source_observation_present':True,'close':10.,'field_issue_mask':0,'assumed_available_at':score}for _ in range(n)];assert status(c,rows,score)=='VALID'
 for f,v in [('source_observation_present',False),('close',None),('close',float('nan')),('close',0.),('field_issue_mask',776),('assumed_available_at',None),('assumed_available_at',score+timedelta(microseconds=1)),('assumed_available_at',score.replace(tzinfo=None))]:
  q=copy.deepcopy(rows);q[0][f]=v;assert status(c,q,score)!='VALID';checks.append({'source_id':sid,'case':f+' reject','pass':True})
 q=copy.deepcopy(rows);q[0]['field_issue_mask']=1|16|32|64|128;assert status(c,q,score)=='VALID';checks.append({'source_id':sid,'case':'otherfieldbits_do_not_reject_close','pass':True})
 short=rows[:max(0,c['container_bars']-1)];assert status(c,short,score)=='INSUFFICIENT_MINIMUM_HISTORY';checks.append({'source_id':sid,'case':'minimum_history_not_relaxed','pass':True})
(H/'input_check_tests.json').write_text(json.dumps({'status':'PASS_WINDOW_PREFIX_FIELD_QUALITY_TIME_GUARDS','checks':checks,'count':len(checks),'real_source_reads':0},indent=2)+'\n');print(len(checks),'input gate fixtures')
