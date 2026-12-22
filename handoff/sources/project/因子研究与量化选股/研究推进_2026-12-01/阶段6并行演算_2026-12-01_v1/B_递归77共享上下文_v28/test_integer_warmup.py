from pathlib import Path
from fixtures import fixture
import component as c
import json,os
H=Path(__file__).resolve().parent;x=fixture();q=x['context']['schedules'][0];x['context']['schedules']=[dict(q,index=1,period_id=x['context']['calendar'][1]['date'][:7].replace('-',''),signal_at=x['context']['calendar'][1]['ready_at'])];z=c.calculate(c.request('TALIB::HT_TRENDMODE'),x);assert len(z['rows'])==2 and all(r['raw']is None and r['status']=='NULL'and r['scalar_kind']=='integer'for r in z['rows']);p=H/'integer_warmup_result.json';assert not p.exists();p.write_text(json.dumps(dict(status='PASS_DECLARED_INTEGER_NULL_WARMUP',PID=os.getpid(),exit_code=0,rows=z['rows'],REAL=0,new_math_count=0),ensure_ascii=False,indent=2)+'\n');print('PASS_INTEGER_WARMUP',os.getpid())
