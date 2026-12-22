"""Fresh native calendar validation in the already-installed board environment."""
from pathlib import Path
import json,sys
import pandas as pd,exchange_calendars as xc
OUT=Path(__file__).resolve().parent
ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究')
SOURCE=ROOT/'因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
native=xc.get_calendar('XNYS',start='1997-12-31',end='2026-12-31').schedule
bound=pd.read_csv(SOURCE);bound['session_date']=pd.to_datetime(bound.session_date)
bound=bound.loc[bound.session_date.between('1997-12-31','2026-12-31')].set_index('session_date')
assert native.index.tolist()==bound.index.tolist()
for field in ['open','close']:
 expected=pd.to_datetime(bound[field],utc=True)
 assert all(a==b for a,b in zip(expected,native[field]))
examples=[]
for day in ['2010-01-29','2010-03-12','2010-03-15','2023-11-24','2025-12-31','2026-01-02']:
 t=pd.Timestamp(day);r=native.loc[t];nextday=native.index[native.index.get_loc(t)+1]
 examples.append({'session_date':day,'open':str(r.open),'close':str(r.close),'next_session':str(nextday.date()),'next_close':str(native.loc[nextday,'close'])})
assert str(native.loc[pd.Timestamp('2023-11-24'),'close'])=='2023-11-24 18:00:00+00:00'
result={'status':'PASS','sessions':len(native),'actual_all_open_close_rows_match':True,'source_calendar':'XNAS alias resolved XNYS,third-party engineering reference','version':xc.__version__,
 'executable':sys.executable,'source':str(SOURCE),'examples':examples,'future_scheduled_not_observed':'dates after source observed coverage are schedule only','not_security_tradeability':True}
(OUT/'calendar_qc.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'status':'PASS','sessions':len(native),'version':xc.__version__}))
