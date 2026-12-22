"""Independent formulas and leaves for the A60 four-anchor check."""
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from datetime import date, datetime
from decimal import Decimal as D, localcontext
from fractions import Fraction as F
from hashlib import sha256
import json
import math

FIELDS = ('high', 'low', 'close', 'closeadj', 'closeunadj', 'volume')
MASK = dict(high=898, low=900, close=776, closeadj=800, closeunadj=832, volume=784)
# Observed gates use the frozen A60 per-role policy; declaration is checked at load.
RF_UNITS = {'prc_highprc_252d':'DIMENSIONLESS_PRICE_RATIO',
            'ami_126d':'MILLION_USD_NORMALIZED_ABSOLUTE_PRICE_RETURN_IMPACT',
            'rmax5_rvol_21d':'DIMENSIONLESS_RETURN_VOL_RATIO',
            'rmax1_21d':'DECIMAL_DAILY_PRICE_INDEX_RETURN',
            'rmax5_21d':'DECIMAL_DAILY_PRICE_INDEX_RETURN'}
MODE = 'legacy-first-strictly-next-XNAS-session-close-v1-assumption'


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode()


def pin_set(items):
    keys = tuple(sorted(set(items)))
    return dict(count=len(keys), sha256=sha256(canonical(keys)).hexdigest(),
                first=keys[0] if keys else None, last=keys[-1] if keys else None)


def month(x):
    return int(x[:4])*12 + int(x[5:7])-1


def label(m):
    y, r = divmod(m, 12)
    return f'{y:04d}-{r+1:02d}'


def stamp(s):
    t = datetime.fromisoformat(s)
    if t.utcoffset() is None:
        raise ValueError('AWARE_CLOCK_REQUIRED')
    return t


def dec(x):
    return D(x.numerator)/D(x.denominator) if isinstance(x,F) else D(x)


def sample_var(values):
    if len(values)<2:
        return None
    ss = sum((x*x for x in values), F())
    return (ss-sum(values,F())**2/len(values))/(len(values)-1)


def nonconstant(values, check_zeros=True):
    v = sample_var(values)
    return v is not None and v>F('0.000001')**2 and (not check_zeros or sum(x==0 for x in values)*10<len(values)*9)


def raw_state(value):
    return 'FINITE' if value is not None else 'SOURCE_NULL'


class Scope:
    def __init__(self, pid, calendar, dates, rows, archives, schedule, oracles, contracts):
        self.pid = pid
        self.dates = dates
        self.close, self.ready, self.ends, self.month_ready = calendar
        self.rows = rows
        self.daily, self.rf = archives
        self.end = schedule['observation_endpoint']
        self.period = schedule['period_id']
        self.target = month(self.end)
        self.signal = stamp(schedule['score_at'])
        self.end_index = bisect_right(dates, self.end)
        self.obs = [d for d in sorted(rows) if d <= self.end]
        self.oracles = oracles
        self.contracts = contracts
        self.month_cache = None
        self.cs_cache = None

    def locator(self, d, field):
        v = self.rows.get(d)
        if v is None:
            return f'A61_REAL:ABSENT:{self.pid}:{d}:{field}'
        return f"A61_REAL:P:{v['rg']}:{v['offset']}:{v['ordinal']}:{field}"

    def clock(self, d):
        r = self.rows.get(d)
        return self.ready[d] if r is None or r['clock'] is None else r['clock']

    def valid(self, d, f, by_signal=False):
        r = self.rows.get(d)
        if r is None or r['clock'] is None or r['mask'] & MASK[f]:
            return False
        v = r[f]
        return (v is not None and math.isfinite(v) and (v>=0 if f=='volume' else v>0)
                and (not by_signal or r['clock']<=self.signal))

    def price(self, d, f, by_signal=False):
        return F(self.rows[d][f]) if self.valid(d,f,by_signal) else None

    def finish(self, source, value, status, reason, direct, dates, grouped=None, reference_clocks=(), details=None):
        grouped = grouped or {}
        all_clocks = [self.clock(d) for d in dates] + list(reference_clocks)
        latest = max(all_clocks, default=None)
        if latest and latest>self.signal:
            status,reason,value,latest='HELD','FUTURE_REQUIRED_DEPENDENCY',None,None
        direct = set(direct)
        flattened = direct - grouped.keys()
        for locs in grouped.values():
            flattened.update(locs)
        spec = self.contracts[source]
        return dict(source_id=source,native_security_id=self.pid,security_id=f'SHARADAR:{self.pid}',
                    period_id=self.period,component_id='raw',source_version=spec['source_version'],
                    project_version=spec['project_version'],parameters=spec['parameters'],raw_kind='float64',
                    raw_value=None if value is None else float(value),state=status,reason=reason,
                    unit_basis=spec['unit'],input_fields=spec['input_fields'],signal_available_at=self.signal.isoformat(),
                    observation_endpoint=self.end,latest_input_available_at=latest.isoformat() if latest else None,
                    actual_published_at=None,actual_available_at=None,
                    direct_locator_set=pin_set(direct), leaf_locator_set=pin_set(flattened),
                    month_leaf_sets={loc:pin_set(xs) for loc,xs in sorted(grouped.items())}, details=details or {})

    def nominal(self, source):
        p = self.price(self.end,'closeunadj',True)
        with localcontext() as ctx:
            ctx.prec=100
            v = (dec(p).ln() if source.endswith(':Price') else abs(p)) if p is not None else None
        return self.finish(source,v,raw_state(v) if p is not None or self.end not in self.rows else 'HELD',
                           'NOMINAL_ENDPOINT', [self.locator(self.end,'closeunadj')],[self.end])

    def high52(self, source):
        obs = [d for d in self.obs if month(d)>=self.target-11]
        valid = [(d,self.price(d,'close')) for d in obs if self.valid(d,'close')]
        bad = [d for d in obs if not self.valid(d,'close') and
               not (self.rows[d]['close'] is None and self.rows[d]['mask']&8 and not self.rows[d]['mask']&(776^8))]
        cur = [(d,v) for d,v in valid if month(d)==self.target]
        v = cur[-1][1]/max(p for _,p in valid) if cur and not bad else None
        return self.finish(source,v,'HELD' if bad else raw_state(v),'SPLIT_CLOSE_LAST_VALID_OVER_WINDOW_HIGH',
                           [self.locator(d,'close') for d in obs],obs,
                           details=dict(valid_current=len(cur),numerator_date=cur[-1][0] if cur else None,
                                        max_dates=[d for d,p in valid if p==max(v for _,v in valid)] if valid else []))

    def monthly_price(self, source):
        if self.month_cache is None:
            if not self.obs:
                self.month_cache = (None, [], {})
            else:
                start = month(self.obs[0])
                panel, physical = [], {}
                for m in range(start,self.target+1):
                    end = self.ends[m]
                    earlier = self.ends[m-1] if m>start else None
                    now = self.price(end,'closeadj')
                    prior = None if earlier is None else self.price(earlier,'closeadj')
                    ret = now/prior-1 if now is not None and prior is not None else None
                    panel.append(dict(month=label(m),price=now,ret=ret,
                                      operator_state='UNKNOWN_RETURN' if ret is None else 'VALID'))
                    physical[m] = [d for d in (earlier,end) if d is not None]
                self.month_cache = start,panel,physical
        start,panel,physical = self.month_cache
        if start is None:
            return self.finish(source,None,'SOURCE_NULL','NO_OBSERVED_INPUT_HISTORY',[],[])
        jkp = source.startswith('JKP')
        if jkp:
            spec = self.oracles['jkp_spec'](source)
            lags = (list(range(spec['i'],spec['j'])) if spec['kind']=='RET_RI_RATIO' else
                    spec['annual_lags'] if spec['part']=='an' else spec['all_lags'])
        else:
            spec = self.oracles['osap_spec'](source)
            lags = spec['lags']
        verified = self.contracts[source]['parameters']
        if any(verified[k]!=value for k,value in spec.items()):
            raise ValueError('INDEPENDENT_SOURCE_SPEC_MISMATCH:'+source)
        months = [self.target-lag for lag in lags if self.target-lag>=start]
        unresolved = any(panel[m-start]['ret'] is None for m in months)
        if jkp and len(panel)<spec['minimum_count']:
            v,state,why = None,'SOURCE_NULL','INSUFFICIENT_MONTH_COUNT'
        elif unresolved:
            v,state,why = None,'HELD','UNRESOLVED_REQUIRED_RETURN'
        else:
            v,why,_ = self.oracles['jkp_answer' if jkp else 'osap_answer'](panel,spec)
            state=raw_state(v)
        grouped = {f'A61_REAL_STOCKS:SHARADAR:{self.pid}:{label(m)}:closeadj_return':
                        [self.locator(d,'closeadj') for d in physical[m]] for m in months}
        dates = {d for m in months for d in physical[m]}
        return self.finish(source,v,state,why,grouped,dates,grouped,
                           details=dict(calendar_slots=len(panel),requested_lags=lags,available_return_months=len(months)))

    def moments(self, source):
        start = bisect_left(self.dates,label(self.target)+'-01')
        deps, returns, bad = set(), [], False
        for i in range(start,self.end_index):
            if i==0:
                deps.add(self.dates[i])
                continue
            d, prev = self.dates[i], self.dates[i-1]
            deps.update((d,prev))
            for day in (d,prev):
                bad |= day in self.rows and not self.valid(day,'closeadj',True)
            x,y = self.price(d,'closeadj',True),self.price(prev,'closeadj',True)
            if x is not None and y is not None:
                returns.append(x/y-1)
        n = len(returns)
        observed = sum(month(d)==self.target for d in self.obs)
        value = None
        if not bad and n:
            if source.endswith(':MaxRet'):
                value=max(returns)
            elif observed>=15:
                mean=sum(returns,F())/n
                v=sum((r-mean)**2 for r in returns)/n
                w=sum((r-mean)**3 for r in returns)/n
                with localcontext() as ctx:
                    ctx.prec=100
                    value=dec(w)/(dec(v)*dec(v).sqrt()) if v else None
        return self.finish(source,value,'HELD' if bad else raw_state(value),'DAILY_EXACT_PRICE_INDEX',
                           [self.locator(d,'closeadj') for d in deps],deps,
                           details=dict(valid_returns=n,observed_days=observed))

    def volume(self, source):
        groups = defaultdict(list)
        for d in self.obs:
            groups[month(d)].append(d)
        fit = sorted(groups)[-60:]
        mean = [m for m in sorted(groups) if m>=self.target-59]
        vols = {m:None if any(not self.valid(d,'volume',True) for d in groups[m]) else
                F(float(sum((F(self.rows[d]['volume']) for d in groups[m]),F())))
                for m in set(fit+mean)}
        ys = [(m,vols[m]) for m in fit if vols[m] is not None]
        means = [vols[m] for m in mean if vols[m] is not None]
        eligible = len(ys)>=30 and len(means)>=30
        used = set(fit+mean) if eligible else set(fit)
        dates = [d for m in used for d in groups[m]]
        bad = any(vols[m] is None for m in used)
        value = None
        if eligible and not bad:
            pairs = [(b-a,y-x) for j,(a,x) in enumerate(ys) for b,y in ys[j+1:]]
            den = sum(x*x for x,y in pairs)
            mv = sum(means,F())/len(means)
            if den and mv:
                value = sum(x*y for x,y in pairs)/den/mv
        return self.finish(source,value,'HELD' if bad else raw_state(value),'OBSERVED_MONTH_VOLUME',
                           [self.locator(d,'volume') for d in dates],dates,
                           details=dict(fit_months=[label(m) for m in fit], mean_months=[label(m) for m in mean]))

    def hl(self, source):
        fields = ('high','low','close','volume')
        if self.cs_cache is None:
            bad = any(not all(self.valid(d,f,True) for f in fields) for d in self.obs)
            daily = [] if bad else self.oracles['independent_hl'](
                [dict(session_date=d,**{f:self.rows[d][f] for f in fields}) for d in self.obs])
            current = [r for r in daily if month(r['date'])==self.target]
            spread = [r['spread'] for r in current if r['spread'] is not None]
            sigma = [r['sigma'] for r in current if r['sigma'] is not None]
            self.cs_cache = bad,spread,sigma
        bad,spread,sigma = self.cs_cache
        values = sigma if source.endswith(':rvolhl_21d') else spread
        minimum = 12 if source.endswith(':BidAskSpread') else 11
        with localcontext() as ctx:
            ctx.prec=100
            value = sum(values,D(0))/len(values) if len(spread)>=minimum and values else None
        return self.finish(source,value,'HELD' if bad else raw_state(value),'CS_OBSERVED_PREFIX',
                           [self.locator(d,f) for d in self.obs for f in fields],self.obs,
                           details=dict(spread_count=len(spread),sigma_count=len(sigma)))

    def reference(self, source):
        name=source.rsplit(':',1)[-1]
        width=1 if name in {'rmax1_21d','rmax5_21d'} else 6 if name=='ami_126d' else 12
        first=bisect_left(self.dates,label(self.target-width+1)+'-01')
        direct,price_days,clocks = set(),set(),[self.month_ready[self.target]]
        held=[]
        records=[]
        def refuse(code):
            held.append(code)
        def public(day,rf=False):
            key = day[:7].replace('-','') if rf else day.replace('-','')
            r = (self.rf if rf else self.daily).get(key)
            if r is None:
                refuse('MISSING_PUBLIC_REFERENCE:'+key)
                return None
            member,line,value=r
            at=self.month_ready.get(month(day))
            direct.add(f'A61_REAL:{"RF" if rf else "FF3"}:{member}:{line}')
            if at is None or at>self.signal:
                refuse('PUBLIC_REFERENCE_CLOCK:'+key)
                return None
            clocks.append(at)
            return value
        def get(day,field):
            direct.add(self.locator(day,field))
            r=self.rows.get(day)
            if r is None:
                price_days.add(day)
                return None
            if r['clock'] is None:
                refuse('UNKNOWN_PRICE_CLOCK:'+day)
                return None
            price_days.add(day)
            if r['clock']>self.signal or r['clock']<self.ready[day]:
                refuse('PRICE_CLOCK:'+day)
                return None
            if r['mask']&MASK[field]:
                return None
            if r[field] is None:
                refuse('UNKNOWN_PRICE:'+day+':'+field)
                return None
            return self.price(day,field)
        if first==0 or first>=self.end_index:
            refuse('MISSING_CALENDAR_PREFIX')
        for i in range(max(first,1),self.end_index):
            d,prev=self.dates[i],self.dates[i-1]
            before=public(prev)
            now=public(d)
            if before is None or not now:
                continue
            a,b = get(d,'closeadj'),get(prev,'closeadj')
            rf = public(d,True)
            if a is None or b is None or rf is None or (date.fromisoformat(d)-date.fromisoformat(prev)).days>14:
                continue
            r=a/b-1
            p=get(d,'close') if name in {'ami_126d','prc_highprc_252d'} else None
            v=get(d,'volume') if name=='ami_126d' else None
            records.append((d,r,r-rf/2100,p,None if p is None or v is None else p*v))
        zero=Counter(d[:7] for d,r,*_ in records if r==0)
        base=[x for x in records if zero[x[0][:7]]<10]
        cur=[r for d,r,*_ in base if month(d)==self.target]
        all_returns=[x[1] for x in base]
        value=None
        if not held:
            if name.startswith('rmax'):
                top=sum(sorted(cur)[-5:],F())/5 if len(cur)>=15 and nonconstant(cur) else None
                if name=='rmax1_21d':
                    value=max(cur) if top is not None else None
                elif name=='rmax5_21d':
                    value=top
                elif top is not None and len(base)>=120 and nonconstant(all_returns):
                    v=sample_var([x[2] for x in base])
                    if v:
                        with localcontext() as ctx:
                            ctx.prec=100
                            value=dec(top)/dec(v).sqrt()
            elif name=='prc_highprc_252d':
                p=[x[3] for x in base if x[3] is not None]
                if len(base)>=120 and len(p)>=120 and nonconstant(p):
                    value=p[-1]/max(p)
            else:
                d=[(x[1],x[4]) for x in base if x[4] is not None]
                nonzero=[abs(r)*10**6/v for r,v in d if v]
                if len(base)>=60 and len(d)>=60 and nonzero and nonconstant(all_returns):
                    value=sum(nonzero,F())/len(nonzero)
        return self.finish(source,value,'HELD' if held else raw_state(value),'FF3_DATE_MASK_RF_PERCENT_SAME_MONTH_DIV2100',
                           direct,price_days,reference_clocks=clocks,
                           details=dict(calendar_width=width,selected=len(base),zero_month_counts=dict(zero),
                                        research_use_not_before=self.month_ready[self.target].isoformat(),held_reasons=held))

    def calculate(self, source):
        if source in ('OSAP:2026.10:Price','JKP153:prc'):
            return self.nominal(source)
        if source.endswith(':High52'):
            return self.high52(source)
        if source.endswith((':MaxRet',':ReturnSkew')):
            return self.moments(source)
        if source.endswith(':VolumeTrend'):
            return self.volume(source)
        if source.endswith((':BidAskSpread',':rvolhl_21d',':bidaskhl_21d')):
            return self.hl(source)
        if source.split(':')[-1] in RF_UNITS:
            return self.reference(source)
        return self.monthly_price(source)
