from pathlib import Path
from unittest.mock import patch
from fractions import Fraction as F
from decimal import Decimal,localcontext
from datetime import datetime
import json,os
from api import H,Registry
from new8_real_dispatch import preflight
T=H/'controller_independent_v2/denied_literal';T.mkdir(parents=True,exist_ok=True);r=Registry();base=H/'tests/new8_closeout';checks=[]
# A false/non-controller authorization cannot reach any of425numeric/CSVpayloads.
proposal=json.loads((H/'new8_exact_input_budget_proposal.json').read_text());private={Path(p['path']).resolve()for g in proposal['groups'].values()for p in g['payloads']};private.add(Path(proposal['D26_target_pool_auxiliary']['path']).resolve());private.update(Path(p['path']).resolve()for p in proposal['D24_auxiliary_exact_pins']);original=Path.read_bytes;opened=[]
def trap(p):
 if p.resolve()in private:opened.append(str(p));raise AssertionError('REAL_BODY_OPEN_BEFORE_AUTHORITY')
 return original(p)
cc=json.loads((base/'HT_MAMA_SHARED_FULL_STATE_V19/calls.json').read_text());scope=dict(version='REAL_NEW8_FIXED_A25_V1',origin='REAL',period_id='202012',signal_at='2021-01-04T21:00:00+00:00')
with patch.object(Path,'read_bytes',trap):
 try:preflight(cc,scope,dict(artifact_root=str(T/'run'),resume=False,real_authorization=dict(path=str(H/'fake_root.json'),bytes=1,sha256='0'*64)),r)
 except ValueError as e:assert str(e)=='EXACT_NEW8_CONTROLLER_AUTHORITY_PATH'
 else:raise AssertionError('FALSE_REAL_AUTHORITY_ALLOWED')
assert not opened;checks.append(dict(test='REAL_WITHOUT_EXACT_ROOT_AUTHORITY_REJECTED',real_body_opens=0,covered_body_paths=len(private)))
# Independent literal fractional ratio/order/weights on the artificial clean fixture.
src=base/'D24_SHARED_NATIVE_COHORT_INDEX';m=json.loads((src/'manifest.json').read_text());ctx=json.loads(Path(m['packet']['path']).read_text());out=json.loads((src/'outputs.json').read_text());expected={};ranks=[]
for label in ['201912','201812','201712','201612','201512']:
 currentyear=int(label[:4])-1;lagyear=currentyear-1;vals=[]
 for sid in ctx['pools'][label]:
  seq=ctx['vintages'][sid];n=next(F(x['value'])for x in seq if x['field']=='revenueusd'and x['reportperiod']==f'{currentyear}-12-31');d=next(F(x['value'])for x in seq if x['field']=='revenueusd'and x['reportperiod']==f'{lagyear}-12-31');vals.append((n/d,int(sid.split(':')[1]),sid))
 ranks.append({sid:i for i,(_,_,sid)in enumerate(sorted(vals,key=lambda x:(-x[0],x[1])),1)})
for sid in ctx['pools']['202012']:expected[sid]=sum((F(w)*rank[sid]for w,rank in zip([5,4,3,2,1],ranks)),F(0))/15
for row in out:
 if row['source_id']!='OSAP:2026.10:MeanRankRevGrowth':continue
 with localcontext()as c:c.prec=80;want=Decimal(expected[row['security_id']].numerator)/Decimal(expected[row['security_id']].denominator)
 assert Decimal(row['raw_value'])==want and row['value_status']=='FINITE';checks.append(dict(test='INDEPENDENT_LITERAL_MEANRANK',security_id=row['security_id'],pass_=True))
(T/'result.json').write_text(json.dumps(dict(status='PASS_REAL_AUTHORITY_DENIAL_AND_LITERAL8_RANK_VALUES',PID=os.getpid(),checks=checks,paid_body_reads=0,all_new8_independent_numeric_oracles=False),indent=2)+'\n');print('PASS_REAL_DENIED_LITERAL',len(checks))
