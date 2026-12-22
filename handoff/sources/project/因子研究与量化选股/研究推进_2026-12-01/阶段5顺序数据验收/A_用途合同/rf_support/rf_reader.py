"""Read-only RF covariate reader. No stock returns, factors or effects."""
from pathlib import Path
import csv,datetime,calendar
from zoneinfo import ZoneInfo
ROOT=Path(__file__).resolve().parent
ROUTES={'FRENCH_DAILY_VINTAGE_202609':('rf_french_daily.csv','period','rf_decimal'), 'JKP_FF_MONTHLY_DIV21_FALLBACK_VINTAGE_202609':('rf_jkp_ff_monthly_div21_daily_proxy.csv','session_date','rf_daily_decimal')}
class RFAvailabilityError(ValueError):pass
class RFReader:
 def __init__(self,route):
  if route not in ROUTES:raise ValueError('Explicit registered RF route required; no default, no zero fallback')
  filename,key,val=ROUTES[route];self.route=route
  with (ROOT/filename).open() as f:self.rows={r[key].replace('-',''):r for r in csv.DictReader(f)}
  self.value=val
 def get(self,date,*,purpose,decision_timestamp=None,historical_available_after=None):
  key=date.replace('-','');datetime.datetime.strptime(key,'%Y%m%d');r=self.rows.get(key)
  if r is None:return {'status':'MISSING_RF','rf_decimal':None,'date':date,'route':self.route}
  if purpose not in ['retrospective_covariate_qc','historical_known_input']:raise ValueError('Purpose must be explicit')
  if purpose=='historical_known_input':
   if not decision_timestamp or not historical_available_after:raise RFAvailabilityError('Historical publication/availability evidence is absent; never infer it from observation date')
   a=datetime.datetime.fromisoformat(historical_available_after);t=datetime.datetime.fromisoformat(decision_timestamp)
   if a.tzinfo is None or t.tzinfo is None:raise RFAvailabilityError('Timezone required')
   if a>t:raise RFAvailabilityError('RF not available by decision clock')
   date_value=datetime.datetime.strptime(key,'%Y%m%d').date()
   if self.route.startswith('JKP_'):date_value=date_value.replace(day=calendar.monthrange(date_value.year,date_value.month)[1])
   period_complete=datetime.datetime.combine(date_value+datetime.timedelta(days=1),datetime.time(),ZoneInfo('America/New_York'))
   if t<period_complete or a<period_complete:raise RFAvailabilityError('Supplied clock precedes complete RF observation period; no intramonth monthly RF lookahead')
   # This only enforces supplied evidence. Caller must bind actual publication receipt/hash.
  return {'status':'OK_COVARIATE_ONLY','rf_decimal':float(r[self.value]),'date':date,'route':self.route,'source_line':int(r['source_line']),'historical_available_after':historical_available_after,'availability_evidence_supplied_by_caller':purpose=='historical_known_input'}
