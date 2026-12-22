from state_oracle import *
from pathlib import Path
import json,os
cases=[]
def ck(name,actual,expected):
 assert actual==expected,(name,actual,expected);cases.append(dict(name=name,actual={k:str(v) if isinstance(v,F) else v for k,v in actual.items()}))
ck('valid_zero_not_missing',ratio(cell(0,'VALID'),cell(100,'VALID')),dict(value=F(0),state='FINITE'))
ck('clocked_sourceNULL_not_zero',ratio(cell(None,'SOURCE_MISSING'),cell(100,'VALID')),dict(value=None,state='SOURCE_NULL'))
ck('cache_gap_not_sourceNULL',ratio(cell(None,'CACHE_GAP'),cell(100,'VALID')),dict(value=None,state='HELD'))
ck('badlatest_not_oldgood',ratio(cell(None,'REJECTED_QUALITY'),cell(100,'VALID')),dict(value=None,state='HELD'))
ck('negativeAT_fallback_unbound',ratio(cell(10,'VALID'),cell(-100,'VALID')),dict(value=None,state='HELD'))
ck('RD_true_sourceNULL_only_zero',rd_zero(cell(None,'SOURCE_MISSING')),dict(value=F(0),state='VALID'))
ck('RD_unknown_not_zero',rd_zero(cell(None,'HELD_UNKNOWN')),dict(value=None,state='HELD_UNKNOWN'))
ck('strict4_discrete_sumonce',four_flow([cell(n,'VALID') for n in [3,5,7,9]]),dict(value=F(24),state='VALID'))
ck('threequarters_not_partial_TTM',four_flow([cell(n,'VALID') for n in [3,5,7]]),dict(value=None,state='CACHE_GAP'))
ck('fourquarters_badquality_not_dropna',four_flow([cell(3,'VALID'),cell(5,'VALID'),cell(None,'REJECTED_QUALITY'),cell(9,'VALID')]),dict(value=None,state='HELD_UNKNOWN'))
(H:=Path(__file__).resolve().parent).joinpath('state_oracle_result.json').write_text(json.dumps(dict(status='PASS_BRANCH_LOCAL_INDEPENDENT_LITERALS',PID=os.getpid(),checks=cases,count=len(cases),scope='Expectations for supplied branch operands only; not162source model/merge answer or production execution',paid_body_reads=0),indent=2)+'\n');print('STATE_ORACLE_PASS',len(cases),os.getpid())
