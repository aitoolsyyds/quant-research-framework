from pathlib import Path
from datetime import datetime,timezone,timedelta
import json,copy,re
from predicate_oracle import answer,Oracle,PROGRAMS
from native import C
H=Path(__file__).resolve().parent;checks=[];score=datetime(2021,1,4,21,tzinfo=timezone.utc)
for sid,c in C.items():
 n=c['container_bars'];base={f:[10.]*n for f in ['open','high','low','close']}
 for kind in ['ragged','short','long_default','NaN','Inf']:
  d=copy.deepcopy(base)
  if kind=='ragged':d['close'].append(10.)
  elif kind=='short':d={f:v[:-1]for f,v in d.items()}
  elif kind=='long_default':d={f:v+[10.]for f,v in d.items()}
  else:d['close'][-1]=float(kind.lower())
  rejected=False
  try:answer(sid,d)
  except(AssertionError,ValueError,OverflowError):rejected=True
  assert rejected;checks.append({'source_id':sid,'case':kind,'rejected':True})
 if c['kind']=='BOUNDED_CONFIRMATION_STATE':
  try:Oracle(base).run(PROGRAMS[sid]);raise RuntimeError('nonexecmustreject')
  except ValueError:checks.append({'source_id':sid,'case':'archived_incomplete_state_AST_NOT_EXECUTABLE','pass':True})
# Source defaults vs C macros, compare actual compilation header not configuration assumption.
source=(H/'source_reference.c').read_text();settings=json.loads((H/'contract.json').read_text())['source_settings']['candle_settings']
for name,(typ,n,f)in settings.items():
 for key,value in [('rangeType',typ),('avgPeriod',n),('factor',f)]:
  m=re.search(r'^#define '+name+'_'+key+r'\s+([0-9.]+)$',source,re.M);assert m and float(m[1])==float(value);checks.append({'setting':name+'_'+key,'source_matches':True})
sites=json.loads((H/'threshold_call_sites.json').read_text());assert all(x['subscripts_validated']for x in sites);checks.append({'case':'all_actual_C_average_calls_validated_including_state_prelude','calls':len(sites),'pass':True})
out={'status':'PASS_SHAPE_NONFINITE_STATE_ARCHIVE_AND_REAL_HEADER_GUARDS','count':len(checks),'checks':checks,'source_data_reads':0};(H/'interface_tests.json').write_text(json.dumps(out,indent=2)+'\n');print(len(checks),'interface checks')
