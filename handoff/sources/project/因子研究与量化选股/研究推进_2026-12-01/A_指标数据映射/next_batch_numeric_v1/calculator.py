"""Nine bounded native-class kernels. Raw/orientation only; no percentile/outcomes."""
from pathlib import Path
import importlib.util
import hashlib
import json
import sys

sys.dont_write_bytecode = True
import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
WORK = HERE.parents[1]
B = WORK / 'B_数据适配'


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    obj = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(obj)
    return obj


daily_store = module('a_bound_daily_store', B/'full_daily_v1/daily_store.py')
frequency = module('a_bound_frequency', B/'frequency_v1/frequency.py')
VERSION = 'next-batch-numeric-v1.0.0'
FORBIDDEN = {'score', 'raw_value', 'oriented_value', 'forward_return', 'entry_wealth', 'exit_wealth'}


def aware(value):
    t = pd.Timestamp(value)
    if pd.isna(t) or t.tzinfo is None:
        raise ValueError('aware timestamp required')
    return t.tz_convert('UTC')


class NativeHistory:
    def __init__(self, frame, sessions, *, data_through_session):
        if any('label' in c.lower() or c.lower() in FORBIDDEN for c in frame):
            raise ValueError('outcomes or scores are not numerical inputs')
        if frame.empty or frame.permaticker.nunique() != 1 or frame.security_id.nunique() != 1:
            raise ValueError('one nonempty native class required')
        self.frame = frame.copy()
        self.frame['date'] = pd.to_datetime(frame.date)
        self.frame = self.frame.sort_values('date').reset_index(drop=True)
        self.pid = int(self.frame.permaticker.iloc[0])
        self.sid = 'SHARADAR:' + str(self.pid)
        if not self.frame.security_id.eq(self.sid).all() or self.frame.snapshot_id.nunique() != 1:
            raise ValueError('native ID or snapshot mismatch')
        if self.frame.date.duplicated().any():
            raise ValueError('duplicate native date')
        if getattr(self.frame.available_at.dtype, 'tz', None) is None:
            raise ValueError('input availability must carry timezone')
        self.snapshot = str(self.frame.snapshot_id.iloc[0])
        self.cal = sessions.sort_values('session_date').copy()
        self.cal['session_date'] = pd.to_datetime(self.cal.session_date)
        self.cal['close_at'] = pd.to_datetime(self.cal.close_at, utc=True)
        if self.cal.session_date.duplicated().any() or not self.cal.close_at.is_monotonic_increasing:
            raise ValueError('invalid calendar')
        self.cal['period'] = self.cal.session_date.dt.to_period('M')
        self.month_sessions = {m: pd.DatetimeIndex(g.session_date) for m,g in self.cal.groupby('period')}
        self.endpoints = {m: ds[-1] for m,ds in self.month_sessions.items()}
        self.close_by_date = self.cal.set_index('session_date').close_at
        self.dates = pd.DatetimeIndex(self.cal.session_date)
        if not self.frame.date.isin(self.dates).all():
            raise ValueError('non-session input')
        self.rows = self.frame.set_index('date', drop=False)
        # Reuse the accepted frequency aggregation for complete-period diagnosis
        # and monthly share volume. Indicator-specific field gates below avoid
        # making a bad high/volume block an unrelated close-only use.
        self.monthly = frequency.aggregate_bars(self.frame, self.cal, 'monthly',
            snapshot_id=self.snapshot, data_through_session=data_through_session)
        if not self.monthly.empty:
            self.monthly['period'] = self.monthly.period_id.map(pd.Period)
            self.monthly = self.monthly.set_index('period')
        self.calls = {}

    def profile_clock(self, period, current_month=False):
        end = self.endpoints[period]
        if not current_month:
            return aware(self.close_by_date.loc[end]) + pd.Timedelta(seconds=1)
        i = self.dates.searchsorted(end, side='right')
        if i >= len(self.dates):
            raise ValueError('calendar lacks delayed availability')
        return aware(self.close_by_date.loc[self.dates[i]]) + pd.Timedelta(seconds=1)

    def dependencies(self, unit, t):
        if unit == 'MOM5_COMPLETE_CLOSEADJ_LAG1':
            j,i = 6,1
        elif unit == 'RET2_COMPLETE_CLOSEADJ':
            j,i = 3,1
        elif unit == 'REV48_COMPLETE_CLOSEADJ':
            j,i = 60,12
        elif unit == 'REV24_LAG13_COMPLETE_CLOSEADJ':
            j,i = 37,13
        else:
            j=i=None
        if j is not None:
            return pd.DatetimeIndex([self.endpoints[t-k] for k in range(j,i-1,-1)]), ['closeadj'], 'ENDPOINT_RATIO'
        if unit == 'DOLVOL_MONTHSUM_LAG2_LOG':
            return self.month_sessions[t-2], ['volume','close'], 'LOG_MONTH_VOLUME'
        if unit == 'NASDAQ_VOLUMESD36_COMPLETE_CURRENT_MONTH':
            ds = [d for m in pd.period_range(t-35,t,freq='M') for d in self.month_sessions[m]]
            return pd.DatetimeIndex(ds), ['volume'], 'SAMPLE_SD_MONTH_VOLUME'
        if unit == 'HIGH52_DAILY_CLOSE_MAX12_CURRENT_MONTH':
            ds = [d for m in pd.period_range(t-11,t,freq='M') for d in self.month_sessions[m]]
            return pd.DatetimeIndex(ds), ['close'], 'CLOSE_HIGH_RATIO'
        if unit == 'RETURN_STDDEV21_END_PREVIOUS_MONTH':
            end = self.endpoints[t-1]
            i = self.dates.searchsorted(end)
            if i < 21:
                raise ValueError('calendar lacks 22-session window')
            return self.dates[i-21:i+1], ['closeadj'], 'POP_SD21_DAILY_RETURNS'
        if unit == 'MAXRET_FULL_CURRENT_MONTH':
            ds = self.month_sessions[t]
            before = self.dates.searchsorted(ds[0])-1
            if before < 0:
                raise ValueError('calendar lacks preceding session')
            return pd.DatetimeIndex([self.dates[before], *ds]), ['closeadj'], 'MAX_DAILY_RETURN'
        raise ValueError('unknown execution unit')

    def compute_unit(self, unit, period_id, *, clock=None, exceptions=()):
        t = pd.Period(str(period_id), freq='M')
        if len(str(period_id))!=6 or str(period_id)!=t.strftime('%Y%m'):
            raise ValueError('period_id must be YYYYMM')
        current = unit in {'HIGH52_DAILY_CLOSE_MAX12_CURRENT_MONTH','MAXRET_FULL_CURRENT_MONTH','NASDAQ_VOLUMESD36_COMPLETE_CURRENT_MONTH'}
        signal = self.profile_clock(t,current) if clock is None else aware(clock)
        dates, fields, operation = self.dependencies(unit,t)
        self.calls[(unit,str(period_id))] = self.calls.get((unit,str(period_id)),0)+1
        rows = self.rows.reindex(dates)
        present = rows.source_row_id.notna()
        # Only the month endpoint close is needed by DolVol; all daily volume
        # is needed. Daily midmonth close quality must not block volume.
        valid = present.copy()
        issue = rows.field_issue_mask.fillna(0).astype('int64')
        relevant = (1<<8)|(1<<9)
        for field in fields:
            bits = {'closeadj':5,'close':3,'volume':4}
            check_rows = pd.Series(True,index=rows.index)
            if operation=='LOG_MONTH_VOLUME' and field=='close':
                check_rows[:] = False
                check_rows.iloc[-1] = True
            values = pd.to_numeric(rows[field], errors='coerce')
            good = np.isfinite(values) & (values.ge(0) if field=='volume' else values.gt(0))
            good &= (issue & (1<<bits[field])).eq(0)
            valid &= ~check_rows | good
        valid &= (issue & relevant).eq(0)
        latest = rows.loc[present,'available_at'].max()
        missing_dates = [d.strftime('%Y-%m-%d') for d in dates[~present.to_numpy()]]
        invalid_dates = [d.strftime('%Y-%m-%d') for d in dates[(present & ~valid).to_numpy()]]
        result = {'period_id':str(period_id),'security_id':self.sid,'permaticker':self.pid,
                  'ticker':str(self.frame.ticker.iloc[0]), 'snapshot_id':self.snapshot,
                  'execution_unit':unit, 'raw_value':None, 'quality_status':'excluded',
                  'exclusion_reason':'', 'signal_available_at':signal.isoformat(),
                  'latest_input_available_at':None if pd.isna(latest) else aware(latest).isoformat(),
                  'input_start':str(dates[0].date()), 'input_end':str(dates[-1].date()),
                  'required_input_rows':len(dates),'present_input_rows':int(present.sum()),
                  'missing_dates':missing_dates,'invalid_dates':invalid_dates,
                  'source_row_ids':[int(x) for x in rows.loc[present,'source_row_id']],
                  'dependency_dates':[str(d.date()) for d in dates], 'input_fields':fields,
                  'operation':operation, 'zero_volume_rows':int(rows.loc[present,'zero_volume'].sum()),
                  'source_representation':'raw','percentile_score':None,
                  'percentile_status':'NOT_COMPUTED_NUMERICAL_SAMPLE_NOT_FULL_ELIGIBLE_POOL',
                  'qualification_status':'NOT_APPLIED_NUMERICAL_CASE_ONLY',
                  'effect_research_executed':False,'execution_ready':False}
        if missing_dates:
            result['exclusion_reason']='MISSING_EXPECTED_INPUT_ROWS'
            return result
        if invalid_dates:
            result['exclusion_reason']='INVALID_REQUIRED_FIELD'
            return result
        if rows.available_at.isna().any() or pd.isna(latest) or aware(latest)>signal:
            result['exclusion_reason']='INPUT_NOT_AVAILABLE_BY_SCORE'
            return result
        if 'closeadj' in fields:
            rights=[x['exception'] for x in exceptions if x['security_id']==self.sid and dates[0].date()<=pd.Timestamp(x['event_date']).date()<=dates[-1].date()]
            if rights:
                result['exclusion_reason']='UNRESOLVED_DEPENDENT_RIGHTS_WINDOW'
                result['rights_exceptions']=rights
                return result
        if operation=='ENDPOINT_RATIO':
            value=float(rows.closeadj.iloc[-1]/rows.closeadj.iloc[0]-1)
        elif operation=='CLOSE_HIGH_RATIO':
            value=float(rows.close.iloc[-1]/rows.close.max())
        elif operation=='LOG_MONTH_VOLUME':
            m=t-2
            if m not in self.monthly.index or not bool(self.monthly.loc[m,'calendar_closed']) or not bool(self.monthly.loc[m,'coverage_complete']):
                result['exclusion_reason']='INCOMPLETE_VOLUME_MONTH'
                return result
            quantity=float(self.monthly.loc[m,'volume'])
            amount=quantity*float(rows.close.iloc[-1])
            if amount<=0 or not np.isfinite(amount):
                result['exclusion_reason']='LOG_DOMAIN_INVALID'
                return result
            value=float(np.log(amount))
        elif operation=='SAMPLE_SD_MONTH_VOLUME':
            months=pd.period_range(t-35,t,freq='M')
            m=self.monthly.reindex(months)
            if m.calendar_closed.isna().any() or not m.calendar_closed.all() or not m.coverage_complete.all():
                result['exclusion_reason']='INCOMPLETE_VOLUME_MONTH'
                return result
            value=float(np.std(m.volume.to_numpy(float),ddof=1))
        else:
            p=rows.closeadj.to_numpy(float)
            returns=p[1:]/p[:-1]-1
            if operation=='POP_SD21_DAILY_RETURNS':
                value=float(np.std(returns,ddof=0))
            else:
                value=float(returns.max())
        if not np.isfinite(value):
            result['exclusion_reason']='NONFINITE_FORMULA_OUTPUT'
            return result
        result.update(raw_value=value,quality_status='valid')
        return result

    def calculate(self, specs, period_id, *, clock_overrides=None, exceptions=()):
        cache={}
        output=[]
        for spec in specs:
            unit=spec['execution_unit']
            clock=None if clock_overrides is None else clock_overrides.get(unit)
            key=(unit,clock)
            if key not in cache:
                cache[key]=self.compute_unit(unit,period_id,clock=clock,exceptions=exceptions)
            r=dict(cache[key])
            sign=spec['direction']['sign']
            r.update(source_id=spec['source_id'],factor_id=spec['source_id'],definition_version=spec['definition_version'],
                     direction=sign,oriented_value=None if sign is None or r['raw_value'] is None else sign*r['raw_value'],
                     output_unit=spec['output_unit'],calculation_version=VERSION,
                     review_release='CONTROLLER_ACCEPTED_R1_SIGN_MINUS1_R2_EXPLICIT_NASDAQ_VARIANT',
                     source_metadata_equivalence_claim=False)
            r['execution_key']=hashlib.sha256((self.sid+'|'+str(period_id)+'|'+unit+'|'+r['signal_available_at']+'|'+self.snapshot).encode()).hexdigest()
            output.append(r)
        return output
