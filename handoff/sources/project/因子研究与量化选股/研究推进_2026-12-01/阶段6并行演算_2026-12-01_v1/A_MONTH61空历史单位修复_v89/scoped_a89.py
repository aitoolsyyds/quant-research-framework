"""ARTIFICIAL supplied calculation for MONTH56 and REFERENCE5 using frozen source math."""
from bisect import bisect_right
from collections import defaultdict
from copy import deepcopy
from datetime import date
from decimal import Decimal
import hashlib
import json
import math
import re
from types import SimpleNamespace, MethodType, FunctionType

from component_reuse import Components, aware

VERSION = 'B49_SCOPED_MONTH_REFERENCE_61_INTEGRITY_V1'
FIELDS = dict(close='USD_PER_SNAPSHOT_SPLIT_SHARE', high='USD_PER_SNAPSHOT_SPLIT_SHARE',
              low='USD_PER_SNAPSHOT_SPLIT_SHARE', closeadj='VENDOR_DISTRIBUTION_ADJUSTED_USD_INDEX',
              closeunadj='USD_PER_EVENT_DATE_SHARE', volume='SNAPSHOT_SPLIT_SHARES')
RF_VINTAGE = 'FF3_FIXED202609_RETROSPECTIVE_MONTHLY_RF_PERCENT_DIV100_DIV21'
RF_UNITS = {'prc_highprc_252d':'DIMENSIONLESS_PRICE_RATIO',
            'ami_126d':'MILLION_USD_NORMALIZED_ABSOLUTE_PRICE_RETURN_IMPACT',
            'rmax5_rvol_21d':'DIMENSIONLESS_RETURN_VOL_RATIO',
            'rmax1_21d':'DECIMAL_DAILY_PRICE_INDEX_RETURN','rmax5_21d':'DECIMAL_DAILY_PRICE_INDEX_RETURN'}


def hash_object(value):
    def default(obj):
        if isinstance(obj,Decimal) and obj.is_finite():
            return {'$decimal': str(obj)}
        raise TypeError(type(obj).__name__)
    wire = json.dumps(value,default=default,sort_keys=True,ensure_ascii=False,allow_nan=False,separators=(',',':'))
    return hashlib.sha256(wire.encode()).hexdigest()


def day(value):
    if type(value) is not str or date.fromisoformat(value).isoformat()!=value:
        raise ValueError('CANONICAL_SESSION_DATE')
    return value


def ids(values):
    if type(values) is not list or not values or any(type(x)is not str or not re.fullmatch(r'ARTIFICIAL:[A-Za-z0-9_]+',x) for x in values) or len(values)!=len(set(values)):
        raise ValueError('EXACT_UNIQUE_ARTIFICIAL_IDS')


class API:
    def __init__(self):
        self.code = Components()
        self.month_ids = tuple(self.code.month_plan['source_ids'])
        self.reference_ids = tuple(self.code.rf.SPECS)
        self.source_ids = self.month_ids+self.reference_ids
        if len(set(self.source_ids))!=61 or len(self.month_ids)!=56 or len(self.reference_ids)!=5:
            raise ValueError('EXACT_61_SOURCE_PARTITION')
        self.catalog = {}
        for sid,spec in self.code.month_units.sources.items():
            self.catalog[sid] = dict(family='MONTH56', source_version=spec['source_version'],
                                     project_version=spec['approved_project_version'], parameters=spec['parameters'],
                                     unit=spec['output_unit'], components=spec['components'], kind=spec['raw_kind'])
        for sid,spec in self.code.rf.SPECS.items():
            b = spec['binding']
            self.catalog[sid] = dict(family='REFERENCE5', source_version=spec['source_version'],
                                     project_version=b['project_version'], parameters=b['parameters'],
                                     unit=RF_UNITS[sid.split(':')[-1]], components=['raw'], kind='float64')
        if self.catalog.keys()!=set(self.source_ids) or any(len(spec['components'])!=1 for spec in self.catalog.values()):
            raise ValueError('SCOPE_CATALOG_PARTITION')

    def prepare(self, packet):
        return Prepared(self,packet)

    def bind(self, prepared, schedules, sources=None):
        if type(prepared)is not Prepared or prepared.api is not self:
            raise ValueError('ARTIFICIAL_PREPARED_INSTANCE_REQUIRED')
        prepared.check_integrity()
        src = list(self.source_ids) if sources is None else deepcopy(sources)
        if type(src)is not list or not src or len(src)!=len(set(src)) or not set(src)<=set(self.source_ids):
            raise ValueError('SELECTED_61_SOURCES_ONLY')
        qs = prepared.validate_schedules(schedules)
        keys = [[sid,p,q['period_id'],part] for sid in src for q in qs for p in q['output_ids']
                for part in self.catalog[sid]['components']]
        return dict(version=VERSION,origin='ARTIFICIAL',purpose='stage6_scoped_computation_correctness',
                    input_manifest_hash=prepared.input_hash, prepared_context_hash=prepared.prepared_hash,
                    reference_manifest_hash=prepared.reference_hash, code_binding=hash_object(self.code.pins),
                    source_contract_hashes={sid:hash_object(self.catalog[sid]) for sid in src},
                    sources=src,schedules=qs,expected_keys=keys)

    def calculate(self, prepared, scope):
        if type(prepared)is not Prepared or prepared.api is not self or scope.get('origin')!='ARTIFICIAL':
            raise ValueError('ARTIFICIAL_PREPARED_INSTANCE_REQUIRED')
        expected = self.bind(prepared,scope['schedules'],scope['sources'])
        if hash_object(expected)!=hash_object(scope):
            raise ValueError('EXACT_SCOPE_INPUT_REFERENCE_KEYS_CONTRACT')
        out = []
        monthly = [sid for sid in scope['sources'] if sid in self.month_ids]
        rf = [sid for sid in scope['sources'] if sid in self.reference_ids]
        hl_limits={}
        if set(monthly)&{'JKP-EXT251:rvolhl_21d','JKP153:bidaskhl_21d','OSAP:2026.10:BidAskSpread'}:
            for q in scope['schedules']:
                for p in q['output_ids']:
                    hl_limits[p]=max(hl_limits.get(p,''),q['observation_endpoint'])
        for q in scope['schedules']:
            if monthly:
                engine = MonthView(prepared,q,hl_limits)
                for sid in monthly:
                    for p in q['output_ids']:
                        row = engine.calculate(sid,p)
                        out.append(self.feature(row,sid,q,scope,'MONTH56'))
        if rf:
            ctx = prepared.rf_context(scope['schedules'])
            core = self.code.rf
            constructor = core.Context
            try:
                core.Context = lambda dto: ctx if dto is ctx else constructor(dto)
                for sid in rf:
                    for row in core.calculate(core.request(sid),ctx)['rows']:
                        q = next(q for q in scope['schedules'] if q['period_id']==row['period_id'])
                        gate = prepared.reference_gate(q,row['statistic_window_calendar_months'])
                        row.update(economic_dependency_end=gate.get('economic_dependency_end'),
                                   research_use_not_before=gate.get('research_use_not_before'),
                                   reference_vintage=RF_VINTAGE)
                        out.append(self.feature(row,sid,q,scope,'REFERENCE5'))
            finally:
                core.Context = constructor
        actual = [(r['source_id'],r['security_id'],r['period_id'],r['component_id']) for r in out]
        if len(actual)!=len(set(actual)) or set(actual)!={tuple(x) for x in scope['expected_keys']}:
            raise ValueError('OUTPUT_KEY_MISMATCH')
        prepared.check_integrity()
        return out

    def feature(self,row,sid,q,scope,family):
        spec=self.catalog[sid]
        if row['origin']!='ARTIFICIAL' or row['source_id']!=sid or row['period_id']!=q['period_id'] or row['security_id'] not in q['output_ids']:
            raise ValueError('EMITTED_NATIVE_KEY_OR_ORIGIN')
        if row['source_version']!=spec['source_version'] or row['project_version']!=spec['project_version']:
            raise ValueError('EMITTED_SOURCE_OR_PROJECT_VERSION')
        if 'parameters' in row and hash_object(row['parameters'])!=hash_object(spec['parameters']):
            raise ValueError('EMITTED_SOURCE_PARAMETERS')
        if aware(row['signal_available_at'])!=aware(q['score_at']):
            raise ValueError('EMITTED_SIGNAL_CLOCK')
        if family=='MONTH56' and row['unit_basis']!=spec['unit']:
            raise ValueError('EMITTED_UNIT')
        if any(row.get(k) is not None for k in ('actual_published_at','actual_available_at','actual_published_available_at')):
            raise ValueError('UNPROVEN_PUBLICATION')
        raw=row['raw']
        status={'VALID':'FINITE','NULL':'SOURCE_NULL'}.get(row['status'],row['status'])
        if status not in {'FINITE','SOURCE_NULL','HELD'} or (status=='FINITE')!=(raw is not None):
            raise ValueError('EXACT_RAW_STATUS')
        if raw is not None and (spec['kind']!='float64' or type(raw) is not float or not math.isfinite(raw)):
            raise ValueError('EXACT_DECLARED_NUMERIC_TYPE')
        clock=row.get('latest_input_available_at',row.get('latest_dependency_available_at'))
        if clock is not None and aware(clock)>aware(q['score_at']):
            if status!='HELD':
                raise ValueError('FUTURE_FINITE_OR_NULL_DEPENDENCY')
            row['rejected_future_dependency_clock']=clock
            clock=None
        if status=='FINITE' and clock is None:
            raise ValueError('FINITE_REQUIRES_CLOCK')
        return dict(row,raw_value=raw,raw_kind=spec['kind'],state=status,unit_basis=spec['unit'],
                    component_id=spec['components'][0],parameters=deepcopy(spec['parameters']),
                    observation_endpoint=q['observation_endpoint'],score=None,actual_published_at=None,
                    actual_available_at=None,latest_input_available_at=clock,
                    input_manifest_hash=scope['input_manifest_hash'],
                    prepared_context_hash=scope['prepared_context_hash'],
                    reference_manifest_hash=scope['reference_manifest_hash'],
                    source_contract_hash=scope['source_contract_hashes'][sid],
                    execution_scope_version=VERSION)


class Prepared:
    """One dense explicit session grid. All indexes are derived from supplied observations."""
    def __init__(self,api,packet):
        if type(packet)is not dict or set(packet)!={'origin','snapshot','calendar_id','ids','sessions','rows','units','reference'} or packet['origin']!='ARTIFICIAL':
            raise ValueError('EXACT_ARTIFICIAL_PACKET_SCHEMA')
        if any(type(packet[k])is not str or not packet[k].startswith('ARTIFICIAL_') for k in ('snapshot','calendar_id')):
            raise ValueError('EXPLICIT_ARTIFICIAL_PROVENANCE')
        ids(packet['ids'])
        if packet['units']!=FIELDS:
            raise ValueError('EXACT_PRICE_VOLUME_ROLE_UNITS')
        self._api=api
        self.packet=deepcopy(packet)
        self.sessions=self.packet['sessions']
        self.ids=self.packet['ids']
        self.days=[day(c['date']) for c in self.sessions]
        self.by_day=dict(zip(self.days,self.sessions))
        if not self.days or self.days!=sorted(set(self.days)) or len(self.days)*len(self.ids)>4096:
            raise ValueError('EXACT_ARTIFICIAL_SESSION_AXIS_CAP4096')
        self.ends={}
        for i,c in enumerate(self.sessions):
            if set(c)!={'date','close_at','input_ready_at'}:
                raise ValueError('EXACT_SESSION_SCHEMA')
            if aware(c['close_at'])>=aware(c['input_ready_at']) or (i and aware(self.sessions[i-1]['input_ready_at'])!=aware(c['close_at'])):
                raise ValueError('EXACT_ORDERED_NEXT_SESSION_CLOCK')
            if i and self.days[i-1][:7]!=c['date'][:7]:
                prior=api.code.month.month_number(self.days[i-1][:7])
                if api.code.month.month_number(c['date'][:7])!=prior+1:
                    raise ValueError('UNCOMPRESSED_CALENDAR_MONTHS')
                self.ends[self.days[i-1][:7]]=self.days[i-1]
        self.raw={}; self.daily=defaultdict(list)
        for row in self.packet['rows']:
            self.validate_row(row)
            sid,d=row['security_id'],row['date']
            if (sid,d) in self.raw:
                raise ValueError('DUPLICATE_NATIVE_SESSION_KEY')
            record=dict(row,session_date=d,calendar_assumed_available_at=self.by_day[d]['input_ready_at'],
                        source_observation_present=row['present'],native_key_state='EXACT_SNAPSHOT_JOIN',
                        _locator=f'{self.packet["snapshot"]}:{sid}:{d}',
                        **{f+'_purpose_quality_ready':row['quality'][f] for f in FIELDS},**row['values'])
            self.raw[sid,d]=record
            self.daily[sid].append(record)
        if len(self.raw)!=len(self.ids)*len(self.days):
            raise ValueError('COMPLETE_EXPLICIT_SECURITY_SESSION_KEY_SET')
        for seq in self.daily.values():
            seq.sort(key=lambda r:r['date'])
        self.reference=self.packet['reference']
        if type(self.reference)is not dict or set(self.reference)!={'identity','vintage','ff3','rf'} or self.reference['vintage']!=RF_VINTAGE or not self.reference['identity'].startswith('ARTIFICIAL_'):
            raise ValueError('EXACT_REFERENCE_VERSION_ROLE_ORIGIN')
        self.input_hash=hash_object({k:v for k,v in self.packet.items() if k!='reference'})
        self.reference_hash=hash_object(self.reference)
        self.month_index, self.pindex=self.build_month_inputs()
        self.hl_daily={}
        self.hl_calls=0
        self._hl_seals={}
        self._gate_seals={}
        self._rf=self.build_rf_context()
        self._prepared_hash=self.current_binding()

    @property
    def api(self):
        return self._api

    @property
    def prepared_hash(self):
        return self._prepared_hash

    def current_binding(self):
        # Daily is an ordered view of the canonical raw grid. Enforce the alias,
        # so an equal-date replacement cannot become a second source of values.
        if set(self.daily)!=set(self.ids) or any(
            len(seq)!=len(self.days) or any(row is not self.raw.get((sid,d)) for d,row in zip(self.days,seq))
            for sid,seq in self.daily.items()
        ):
            raise ValueError('PREPARED_INPUT_MUTATED')
        month=dict(origins=self.month_index.origins,panels=self.month_index.panels,
                   rows=[[s,m,r] for (s,m),r in self.month_index.rows.items()])
        rf=self._rf
        return hash_object(dict(packet=self.packet, input_hash=self.input_hash,
                           reference=self.reference, reference_hash=self.reference_hash,
                           raw=[[s,d,r] for (s,d),r in self.raw.items()],
                           ids=self.ids,sessions=self.sessions,ends=self.ends,days=self.days,by_day=self.by_day,
                           month=month,p=[[s,d,r] for (s,d),r in self.pindex.rows.items()],
                           rf=rf.rf,ff=rf.ff,rf_rows=[[p,d,r] for (p,d),r in rf.rows.items()],
                           rf_snapshot=rf.dto['snapshot_id'],rf_sessions=rf.sessions,
                           rf_dates=rf.dates,rf_index=rf.index,
                           rf_timeline=[[d.isoformat(),t.isoformat()] for d,t in rf.session_timeline]))

    def check_integrity(self):
        # Memos may legitimately grow after prepare. Verify the exact entries
        # sealed when the frozen kernels wrote them, separately from input binding.
        try:
            same_input=self.current_binding()==self.prepared_hash
            same_memos=all(cache.keys()==seals.keys() and all(
                hash_object(value)==seals[key] for key,value in cache.items()
            ) for cache,seals in ((self.hl_daily,self._hl_seals),(self._rf.gate_cache,self._gate_seals)))
        except (AttributeError,KeyError,TypeError,ValueError) as err:
            raise ValueError('PREPARED_INPUT_MUTATED') from err
        if not same_input or not same_memos:
            raise ValueError('PREPARED_INPUT_MUTATED')

    def validate_row(self,row):
        fields={'origin','security_id','date','present','values','quality','assumed_available_at','field_issue_mask','actual_published_at','actual_available_at','locator'}
        if set(row)!=fields or row['origin']!='ARTIFICIAL' or row['security_id'] not in self.ids or row['date'] not in self.by_day:
            raise ValueError('EXACT_ARTIFICIAL_GRID_ROW')
        if type(row['present'])is not bool or type(row['field_issue_mask'])is not int or row['field_issue_mask']<0:
            raise ValueError('OBSERVATION_AND_QUALITY_MASK_TYPES')
        if row['actual_published_at'] is not None or row['actual_available_at'] is not None or not row['locator'].startswith('ARTIFICIAL:'):
            raise ValueError('EXACT_ARTIFICIAL_LOCATOR_AND_ACTUAL_NULL')
        if set(row['values'])!=set(FIELDS) or set(row['quality'])!=set(FIELDS) or any(type(x)is not bool for x in row['quality'].values()):
            raise ValueError('EXACT_FIELD_AND_QUALITY_GRID')
        if any(v is not None and (type(v)is not float or not math.isfinite(v)) for v in row['values'].values()):
            raise ValueError('EXACT_FINITE_PRICE_FLOAT64')
        if not row['present'] and any(v is not None for v in row['values'].values()):
            raise ValueError('ABSENT_GRID_CANNOT_HAVE_VALUES')
        at=row['assumed_available_at']
        if at is not None and aware(at)<aware(self.by_day[row['date']]['input_ready_at']):
            raise ValueError('BEFORE_ASSUMED_SESSION_AVAILABILITY')

    def validate_schedules(self,schedules):
        if type(schedules)is not list or not schedules:
            raise ValueError('NONEMPTY_EXPLICIT_SCHEDULES')
        seen=set()
        for q in schedules:
            if set(q)!={'period_id','score_at','observation_endpoint','output_ids'}:
                raise ValueError('EXACT_SCHEDULE_FIELDS')
            endpoint=day(q['observation_endpoint'])
            period=endpoint[:7].replace('-','')
            if q['period_id']!=period or self.ends.get(endpoint[:7])!=endpoint or not '2010'<=endpoint[:4]<='2025' or period in seen:
                raise ValueError('EXACT_COMPLETED_MONTH_ENDPOINT_2010_2025')
            seen.add(period)
            ids(q['output_ids'])
            if not set(q['output_ids'])<=set(self.ids):
                raise ValueError('OUTPUT_IDS_MUST_BE_SUPPLIED')
            if aware(q['score_at'])<aware(self.by_day[endpoint]['input_ready_at']):
                raise ValueError('BEFORE_ENDPOINT_AVAILABLE')
        return deepcopy(schedules)

    def intrinsic_good(self,r,f):
        return self.api.code.month_methods['good'](None,r,f)

    def cell(self,r,f):
        # A real missing clock remains distinguishable through the field state/locator.
        return dict(locator=r['locator']+':'+f,field=f,
                    assumed_available_at=r['assumed_available_at'] or r['calendar_assumed_available_at'],
                    state='VALID' if self.intrinsic_good(r,f) else 'HELD' if r['present'] else 'KNOWN_ABSENT_OBSERVATION')

    def build_month_inputs(self):
        m=self.api.code.month
        month=object.__new__(m.MonthlyContext)
        p=object.__new__(m.DailyPContext)
        month.rows={}; month.origins={}; month.panels={}; p.rows={}
        for sid,seq in self.daily.items():
            first=next((r['date'] for r in seq if r['present']),None)
            if first is None:
                continue
            start=m.month_number(first[:7])
            month.origins[sid]=start
            for label,d in self.ends.items():
                mi=m.month_number(label)
                if mi<start:
                    continue
                now=self.raw[sid,d]
                previous=self.ends.get(m.month_string(mi-1)) if mi>start else None
                prev=self.raw[sid,previous] if previous else None
                deps=[self.cell(r,'closeadj') for r in (prev,now) if r is not None]
                valid=prev is not None and self.intrinsic_good(prev,'closeadj') and self.intrinsic_good(now,'closeadj')
                reason=None if valid else 'LEFT_CENSORED_PROJECT_FIRST_RETURN' if mi==start else 'MISSING_EXACT_CALENDAR_ENDPOINT'
                month.rows[sid,mi]=dict(security_id=sid,month=label,
                                        value=now['closeadj']/prev['closeadj']-1 if valid else None,
                                        state='VALID' if valid else 'HELD',reason=reason,origin='ARTIFICIAL',
                                        assumed_available_at=max((x['assumed_available_at'] for x in deps),key=aware),
                                        locator=f'{self.packet["snapshot"]}:{sid}:{label}:closeadj_return',dependencies=deps)
            # The same D29 state mapping and ordered calendar are built once per class.
            panel=[]
            last=m.month_number(max(self.ends)) if self.ends else start-1
            for mi in range(start,last+1):
                rr=month.rows.get((sid,mi))
                state='STRUCTURAL_PROJECT_BOUNDARY' if rr is None else ('UNKNOWN_RETURN' if rr['state']=='HELD' else rr['state'])
                panel.append(dict(month=m.month_string(mi),ret=rr['value'] if rr else None,operator_state=state))
            month.panels[sid]=panel
            for r in seq:
                if not r['present']:
                    continue
                dep=self.cell(r,'close');v=r['close'];mask=r['field_issue_mask']
                proof=v is None and mask&8 and not mask&(776^8)
                state='VALID' if dep['state']=='VALID' else 'PROVED_SOURCE_NULL' if proof else 'HELD'
                p.rows[sid,r['date']]=dict(dep,security_id=sid,date=r['date'],state=state,
                    value=v if state=='VALID' else None,origin='ARTIFICIAL',
                    null_proof='ARTIFICIAL_EXPLICIT_SOURCE_NULL' if proof else None)
        return month,p

    def build_rf_context(self):
        code=self.api.code
        rf=deepcopy(self.reference['rf'])
        for row in rf['rows']:
            if isinstance(row['value'],Decimal):
                # C46 explicitly consumes vendor percent as float64. Preserve the exact
                # supplied decimal in packet binding, and convert only at that boundary.
                if not row['value'].is_finite():
                    raise ValueError('FINITE_RF_SOURCE_DECIMAL')
                row['value']=float(row['value'])
        ff=deepcopy(self.reference['ff3'])
        for row in ff['rows']+rf['rows']:
            if not row['locator'].startswith('ARTIFICIAL:'):
                raise ValueError('ARTIFICIAL_REFERENCE_LOCATOR')
            if row['assumed_available_at'] is not None:
                aware(row['assumed_available_at'])
        rows=[]
        for (sid,d),r in self.raw.items():
            fields={}
            for role,(source,unit) in code.rf.UNITS.items():
                f=source.split('.')[-1];value=r[f]
                if not r['present']:
                    state='SOURCE_NULL'
                elif not r['quality'][f] or r['field_issue_mask']&code.month_plan['masks'][f]:
                    state='KNOWN_INVALID'
                elif value is None:
                    state='UNKNOWN'
                else:
                    state='VALID'
                fields[role]=dict(value=value,state=state,source_field=source,unit=unit,
                                  snapshot_id=self.packet['snapshot'],locator=r['locator']+':'+f,
                                  assumed_available_at=r['assumed_available_at'] if r['present'] else r['calendar_assumed_available_at'])
            rows.append(dict(security_id=sid,date=d,fields=fields))
        # The time gate's session injector is instance-local. No calendar file is opened.
        time = SimpleNamespace()
        code.execute('completed_period',code.tree('completed_period').body,vars(time))
        module=code.rf.module
        try:
            code.rf.module=lambda name: time if name=='completed_period' else module(name)
            ctx=code.rf.Context(dict(origin='ARTIFICIAL',calendar_id=self.packet['calendar_id'],
                   snapshot_id=self.packet['snapshot'],ids=self.ids,sessions=self.sessions,rows=rows,
                   ff3=ff,rf=rf,schedules=[]))
        finally:
            code.rf.module=module
        ctx.session_timeline=tuple(ctx.time.load_sessions()[0])
        ctx.time.load_sessions=lambda path=None: (ctx.session_timeline,None)
        ctx.gate_cache={}
        original=ctx.time.evaluate_time
        def memo(dependencies,score,*,purpose,route_id):
            key=tuple(dependencies),score,purpose,route_id
            if key not in ctx.gate_cache:
                entry=original(dependencies,score,purpose=purpose,route_id=route_id)
                ctx.gate_cache[key]=entry
                self._gate_seals[key]=hash_object(entry)
            return ctx.gate_cache[key]
        ctx.time.evaluate_time=memo
        return ctx

    def rf_context(self,schedules):
        ctx=self._rf
        ctx.scores=[{k:q[k] for k in ('period_id','score_at','output_ids')} for q in schedules]
        return ctx

    def reference_gate(self,q,width):
        end=self.api.code.rf.month(q['period_id'])
        positions=[i for i,d in enumerate(self.days)
                   if end-width+1<=self.api.code.rf.month(d[:7].replace('-',''))<=end]
        deps=tuple(sorted({self.days[i] for i in positions}|{self.days[i-1] for i in positions if i>0}))
        time=self._rf.time
        return self._rf.gate_cache.get((deps,q['score_at'],time.PURPOSE,time.ROUTE),{})

    def hl_prefix(self,sid,limit):
        cached=self.hl_daily.get(sid)
        if cached is None or cached[0]<limit:
            rows=[]
            for r in self.daily[sid]:
                if r['date']>limit:
                    break
                if not r['present']:
                    continue
                if not all(self.intrinsic_good(r,f) for f in ('high','low','close','volume')):
                    break
                rows.append({k:r[k] for k in ('date','high','low','close','volume')})
            entry=(limit,self.api.code.hl.hl_daily(rows))
            self.hl_daily[sid]=entry
            self._hl_seals[sid]=hash_object(entry)
            self.hl_calls+=1
        return self.hl_daily[sid][1]


class MonthView:
    def __init__(self,prepared,q,hl_limits):
        self.prepared=prepared
        self.q=q
        self.hl_limits=hl_limits
        self.period=q['period_id'];self.month=q['observation_endpoint'][:7];self.signal=q['score_at']
        self.cal=prepared.days[:bisect_right(prepared.days,q['observation_endpoint'])]
        self.daily={p:prepared.daily[p][:len(self.cal)] for p in q['output_ids']}
        self.rowlookup=prepared.raw
        self.hl=prepared.api.code.hl
        self.mom=prepared.api.code.month_moments
        self.test_only=True
        self.hl_summary={}
        self.methods=prepared.api.code.month_methods
        self.dep=MethodType(self.methods['dep'],self)
        self.mc=SimpleNamespace(calculate=self.monthly_calculate)
        self.pc=SimpleNamespace(calculate=self.daily_p_calculate)
        self.result=MethodType(self.methods['result'],self)
        mod=prepared.api.code.month
        self.month_kernel=self.bind_result(mod.MonthlyContext.calculate)
        self.daily_p_kernel=self.bind_result(mod.DailyPContext.calculate)

    def bind_result(self,kernel):
        return FunctionType(kernel.__code__,dict(kernel.__globals__,result=self.result))

    def good(self,r,f):
        return self.prepared.intrinsic_good(r,f) and aware(r['assumed_available_at'])<=aware(self.signal)

    def hl_for(self,sid):
        if sid not in self.hl_summary:
            self.hl_summary[sid]=self.hl.hl_summary(self.prepared.hl_prefix(sid,self.hl_limits.get(sid,self.cal[-1])),self.month)
        return self.hl_summary[sid]

    def emit(self,*args,**kw):
        output=self.methods['emit'](self,*args,**kw)
        return self.prepared.api.code.month_units.native(output)

    def monthly_calculate(self,sid,p,month,signal):
        m=self.prepared.api.code.month
        start=self.prepared.month_index.origins.get(p)
        if start is None or start>m.month_number(month):
            unit=self.prepared.api.code.month_units.sources[sid]['native_unit']
            return self.emit(sid,p,None,'SOURCE_NULL','NO_OBSERVED_INPUT_HISTORY',[],{},units=unit)
        return self.month_kernel(self.prepared.month_index,sid,p,month,signal)

    def daily_p_calculate(self,p,month,signal):
        return self.daily_p_kernel(self.prepared.pindex,p,month,signal)

    def calculate(self,sid,p):
        return self.methods['calculate'](self,sid,p)
