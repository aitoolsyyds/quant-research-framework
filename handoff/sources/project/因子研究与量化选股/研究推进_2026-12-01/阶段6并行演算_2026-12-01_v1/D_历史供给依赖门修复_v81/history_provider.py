"""D79 annual-fact supply. Node lookup and existing selectors only, no factor math."""
import ast
from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import date, datetime
from pathlib import Path
import sys
from types import MappingProxyType, ModuleType, SimpleNamespace

import numpy as np
import pyarrow as pa

FIELDS=('revenue','revenueusd','rnd')
ORD='parquet_physical_ordinal'
STATES={0:'EXCLUDED',1:'ELIGIBLE',2:'UNKNOWN'}
NOTICE='D24_C68_MONTHEND_MEMBERSHIP_FINANCIAL_ASOF_STRICT_NEXT_CLOSE'


def require(ok,reason):
    if not ok:
        raise ValueError(reason)


def pure_functions(raw,path,names,environment=None):
    """Compile original functions from content-pinned public files. No source runners import."""
    tree=ast.parse(raw,filename=path)
    nodes=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in names]
    require({n.name for n in nodes}==set(names),'PINNED_PUBLIC_FUNCTIONS_MISSING')
    scope=dict(environment or {})
    exec(compile(ast.Module(body=nodes,type_ignores=[]),path,'exec'),scope)
    return SimpleNamespace(**{n:scope[n] for n in names})


def module(name,pin,reader):
    obj=ModuleType(name)
    obj.__file__=pin['path']
    exec(compile(reader(pin),pin['path'],'exec'),obj.__dict__)
    return obj


def components(plan,reader):
    c=plan['public_code']
    def one(name):
        matches=[p for k,p in c.items() if k.endswith(name)]
        require(len(matches)==1,'AMBIGUOUS_PUBLIC_DEPENDENCY:'+name)
        return matches[0]
    def select(file,names,env=None):
        p=one(file)
        return pure_functions(reader(p),p['path'],names,env)
    baseline=select('D31/aware',('aware',),{'datetime':datetime})
    d49=select('D_财报162跨日期人工输入适配_v49/adapter.py',('_visible_cell',),
               {'D31':baseline,'MappingProxyType':MappingProxyType})
    d51=select('D_财报非依赖通知解除修复_v51/adapter.py',('select_with_clearance',),
               {'aware':baseline.aware,'original_select':d49._visible_cell,'MappingProxyType':MappingProxyType})
    d60=module('_d79_d60_supply',one('native_supply.py'),reader)
    d57=module('_d79_d57_report',one('materialize.py'),reader)
    d55=module('_d79_d55_references',one('run_keys_v2.py'),reader)
    # history_inputs expects three pure names from D68's CLI module. Bind the
    # original function and constants ONLY during its import.
    p=one('prepare_history.py')
    raw=reader(p)
    stub=ModuleType('prepare_history')
    stub.require=require
    for name in ('ARY_FIELDS','ORD'):
        assign=next(n for n in ast.parse(raw).body if isinstance(n,ast.Assign)
                   and any(isinstance(t,ast.Name) and t.id==name for t in n.targets))
        setattr(stub,name,ast.literal_eval(assign.value))
    require((stub.ARY_FIELDS,stub.ORD)==(FIELDS,ORD),'D68_CONSTANT_DRIFT')
    previous=sys.modules.get('prepare_history')
    sys.modules['prepare_history']=stub
    try:
        h=module('_d79_d68_annual_inputs',one('history_inputs.py'),reader)
    finally:
        if previous is None:
            sys.modules.pop('prepare_history',None)
        else:
            sys.modules['prepare_history']=previous
    d59=select('runner.py',('generic_notices',),{'date':date,'bisect_right':bisect_right,'check':require})
    return SimpleNamespace(h=h,d55=d55,d57=d57,d60=d60,d51=d51,d59=d59)


class NodeRoster:
    """Keep the matrix once. Report cut and qualification known-clock remain distinct."""
    def __init__(self,items,arrays,index,sessions,origin):
        self.origin=origin
        ids=arrays['native']
        stationary=index['exact_native_axis_count']
        require(ids.ndim==1 and ids.dtype==np.int64 and len(ids)==stationary and (ids>0).all()
                and len(set(map(int,ids)))==stationary,'CANONICAL_NATIVE_AXIS')
        if origin=='REAL':
            require(stationary==21052 and index['origin']=='REAL_NATIVE_PREPARED_QUALIFICATION_ONLY'
                    and len(items)==69,'REAL_D66_EXACT_POOL')
        elif origin!='ARTIFICIAL':
            raise ValueError('EXPLICIT_DTO_ORIGIN')
        self.native=tuple(map(int,ids))
        self.positions={f'SHARADAR:{n}':i for i,n in enumerate(self.native)}
        self.days={str(v):i for i,v in enumerate(arrays['date'])}
        require(len(self.days)==len(arrays['date']),'UNIQUE_ROSTER_DAYS')
        # Native/name and date axes above are detached. Own the corresponding
        # flags and locator buffers before validating counts or exposing queries.
        def snapshot(name):
            value=np.array(arrays[name],copy=True,order='C')
            value.setflags(write=False)
            return value
        self.state=snapshot('state')
        self.master=snapshot('master_line')
        self.reason=snapshot('reason')
        self.exchange=snapshot('exchange_line')
        self.sic=snapshot('sic_line')
        self.life=snapshot('life_line')
        require(self.state.shape==(len(self.days),stationary) and self.state.dtype==np.uint8
                and self.master.shape==(stationary,) and self.master.dtype==np.int32
                and all(a.shape==self.state.shape for a in (self.reason,self.exchange,self.sic,self.life))
                and set(np.unique(self.state))<=set(STATES),'ROSTER_MATRIX_SHAPE')
        require(index['state_codes']=={'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2}
                and index['actual_published_at'] is index['actual_available_at'] is None,'ROSTER_STATE_DICTIONARY')
        self.reasons={v:k for k,v in index['reason_codes'].items()}
        require(set(np.unique(self.reason))<=self.reasons.keys(),'UNKNOWN_ROSTER_REASON_CODE')
        self.nodes={}
        recorded={f['date']:f for f in index['dates']}
        sess_days,sess_closes=sessions
        for it in items:
            n=dict(it['node'])
            d=n['date_key']
            key=n['key']
            require(d in self.days and key not in self.nodes and key.startswith('HISTORY:')
                    and d==n['observation'] and n['policy']==NOTICE
                    and n['actual_published_at'] is n['actual_available_at'] is None,'EXACT_HISTORY_NODE')
            day=date.fromisoformat(d)
            i=bisect_right(sess_days,day)
            h=datetime.fromisoformat(n['known_at_model'])
            cut=datetime.fromisoformat(n['asof_at'])
            require(0<i<len(sess_days) and day==sess_days[i-1] and h==sess_closes[i-1] and
                    cut==sess_closes[i] and h.utcoffset() is not None and cut.utcoffset() is not None,
                    'MATCH_OWN_NODE_SESSION_CLOCKS')
            evidence=recorded[d]
            claim=[r for r in evidence['nodes'] if r['key']==key]
            require(len(claim)==1 and claim[0]['policy']==n['policy'] and claim[0]['known_at']==n['known_at_model'],
                    'PINNED_D66_NODE_PROOF')
            counts={STATES[k]:int(np.count_nonzero(self.state[self.days[d]]==k)) for k in STATES}
            require({k:v for k,v in counts.items() if v}=={k:v for k,v in evidence['counts'].items() if v},'NODE_COUNT_DIFF')
            self.nodes[key]=dict(node=n,uses=tuple(MappingProxyType(dict(u)) for u in it['uses']),
                                 fields=frozenset(it['necessary_numeric_fields']),counts=counts)

    def slot(self,key,sid):
        row=self.days[self.nodes[key]['node']['date_key']]
        i=self.positions[sid]
        return dict(state=STATES[int(self.state[row,i])],reason=self.reasons[int(self.reason[row,i])],
                    locator=dict(roster_date=self.nodes[key]['node']['date_key'],master_line=int(self.master[i]),
                                 native_column=i,exchange_line=int(self.exchange[row,i]),sic_line=int(self.sic[row,i]),
                                 life_line=int(self.life[row,i])))

    def members(self,key):
        row=self.state[self.days[self.nodes[key]['node']['date_key']]]
        return tuple(sid for sid,i in self.positions.items() if row[i]==1)


class HistoryProvider:
    """One source-keyed ARY index plus a small set of scoped unresolved claims."""
    def __init__(self,core,roster,sessions,master,routes,notice_candidates):
        self.c=core
        self.roster=roster
        self.sessions=sessions
        self.master=master
        self.routes=routes
        self.notices=list(notice_candidates)
        direct=[]
        self.unresolved_notices=defaultdict(list)
        for n in self.notices:
            sid=n['snapshot_notice_native_id']
            raw=n['source_fields'].get('filing_date')
            try:
                d=date.fromisoformat(raw)
            except (TypeError,ValueError):
                if sid is not None:
                    self.unresolved_notices[sid].append(n['source_csv_record_number'])
                continue
            if sid is not None and d<=sessions[0][-1] and bisect_right(sessions[0],d)==len(sessions[0]):
                self.unresolved_notices[sid].append(n['source_csv_record_number'])
            elif sid is not None:
                direct.append(n)
        self.scope_notices=defaultdict(list)
        for n in core.d59.generic_notices({'selected':direct},sessions):
            self.scope_notices[n['native_id']].append(n)
        self.rows=defaultdict(lambda:defaultdict(list))
        self.unknown=defaultdict(lambda:defaultdict(list))
        self.unscoped=defaultdict(list)
        self.ordinal_part={}
        self.bind_counts=Counter()
        self.coverage={}

    def append_tape(self,part_id,table,lo,hi):
        for t in table:
            require(t.schema.field(ORD).type==pa.int64(),'EXACT_ARROW_INT64_ORDINAL')
        axes=[t[ORD].to_pylist() for t in table]
        require(axes[0]==axes[1]==axes[2] and axes[0]==sorted(set(axes[0]))
                and all(type(x) is int and lo<=x<=hi and x not in self.ordinal_part for x in axes[0]),
                'EXACT_D73_THREE_AXIS_AND_PART')
        require(all(table[0][f].type==pa.decimal256(76,18) for f in FIELDS),'EXACT_DECIMAL_TYPE')
        for o in axes[0]:
            self.ordinal_part[o]=part_id
        index,diagnostic,loc=self.c.h.identity_and_clocks(pa,self.c.d57,self.c.d60,table,
                                              self.sessions,self.master,self.routes,self.notices,
                                              origin=self.roster.origin)
        for (sid,dimension,rp),versions in index.items():
            require(dimension=='ARY','ARY_ONLY')
            self.rows[sid][rp].extend(versions)
        bound={(r['ordinal'],r['target']) for versions in index.values() for r in versions}
        for r in diagnostic:
            self.bind_counts[r['state']]+=1
            sid=r['target']
            if (r['ordinal'],sid) in bound or r['decoded_native_id'] not in (None,sid):
                continue
            keys=[rp for dim,rp in self.c.d60.report_keys(r['dim'],r['rp'],r['source_evidence'],
                            r['source_evidence']['source_key_context_equal']) if dim=='ARY']
            small={k:r[k] for k in ('ordinal','filing','clock','rp','state')}
            if not keys:
                self.unscoped[sid].append(small)
            for rp in keys:
                self.unknown[sid][rp].append(small)
        self.bind_counts['unassigned_fact_rows']+=sum(not e['candidate_native_states'] for e in loc)
        self.bind_counts['retained_physical_rows']+=len(axes[0])

    def certify(self,proofs):
        # Empty or incomplete prepared rows never mint source-null status.
        self.coverage={s:p for s,p in proofs.items() if s in self.roster.positions and
                       p.get('complete_native_and_temporal_domain') is True and p.get('locator')}

    def _node(self,key):
        return self.roster.nodes[key]['node']

    @staticmethod
    def _possible(row,cut):
        return row['clock']<=cut if row['clock'] is not None else (
            row['filing'] is None or row['filing']<=cut.date())

    def _held(self,key,field,reason,ordinals=(),notice_locs=()):
        return dict(value=None,state='HELD_UNKNOWN',reason=reason,field=field,source_node=key,
            cutoff=self._node(key)['asof_at'],actual_published_at=None,actual_available_at=None,
            version_ordinals=sorted(set(ordinals)),notice_locators=list(notice_locs),selection_clock=None,
            origin=self.roster.origin,version_evidence=[],currency=None,entity_boundary=None)

    def report(self,key,sid,rp,field):
        require(sid in self.roster.positions and type(rp) is date and field in self.roster.nodes[key]['fields'],
                'BOUND_NODE_NATIVE_REPORT_FIELD')
        n=self._node(key)
        cut=self.c.h.aware(n['asof_at'])
        uncertain=[r['ordinal'] for r in self.unknown[sid].get(rp,()) if self._possible(r,cut)]
        uncertain.extend(r['ordinal'] for r in self.unscoped[sid] if self._possible(r,cut))
        if uncertain:
            a=self._held(key,field,'UNRESOLVED_NATIVE_REPORT_CANDIDATE',uncertain)
        elif self.unresolved_notices[sid] and any(self._possible(r,cut) for r in self.rows[sid].get(rp,())):
            a=self._held(key,field,'UNRESOLVED_NONRELIANCE_FILING_DAY',
                notice_locs=[f'D55:NOTICE:{i}' for i in self.unresolved_notices[sid]])
        else:
            a=self.c.h.visible_input(self.c.d60,self.c.d51.select_with_clearance,self.rows[sid].get(rp,()),
                                     n,field,(),self.scope_notices[sid])
        a['reporting_currency']=a['currency']
        a['currency']='USD' if field=='revenueusd' else a['currency']
        a['amount_role']='OFFICIAL_USD_SCALE_0' if field=='revenueusd' else 'NATIVE_SAME_REPORT_CURRENCY_SCALE_0'
        a['scale_power10']=0
        a['source_parts']=[self.ordinal_part[o] for o in a['version_ordinals']]
        return a

    def possible_periods(self,key,sid):
        require(sid in self.roster.positions,'CANONICAL_NATIVE_REQUIRED')
        cut=self.c.h.aware(self._node(key)['asof_at'])
        return tuple(sorted(rp for rp in self.rows[sid].keys()|self.unknown[sid].keys()
                     if any(self._possible(r,cut) for r in (*self.rows[sid].get(rp,()),*self.unknown[sid].get(rp,())))))

    def carrier_period(self,key,sid):
        cut=self.c.h.aware(self._node(key)['asof_at'])
        if any(self._possible(r,cut) for r in self.unscoped[sid]):
            return None,'HELD_UNRESOLVED_REPORT_KEY'
        dates=self.c.h.carrier_keys(self.possible_periods(key,sid),self._node(key))
        if dates:
            return dates[-1],'CONDITIONAL_REPORT_CANDIDATE_REQUIRE_FIELD_SELECTION'
        return None,('SOURCE_NULL_PROVEN_NO_ANNUAL_CARRIER' if sid in self.coverage else 'HELD_UNPROVED_ARY_HISTORY')

    def rank_pair(self,key,lag,sid):
        require(any(u['use']=='HISTORICAL_RANK' and u.get('lag_node')==lag for u in self.roster.nodes[key]['uses']),
                'DECLARED_RANK_LAG_ONLY')
        self.c.h.role_window(self._node(key),self._node(lag))
        def cell(n):
            rp,s=self.carrier_period(n,sid)
            return dict(node=n,carrier=rp,status=s,cell=self.report(n,sid,rp,'revenueusd') if rp else None)
        return cell(key),cell(lag)

    def release_cohort(self,anchor,key,sid):
        require(any(u['anchor']==anchor and u['use']=='C68_TARGET_ARY_CARRIER_MEMBERSHIP'
                    and u['source'].endswith(':RDAbility') for u in self.roster.nodes[key]['uses']),
                'DECLARED_RD_TARGET_CARRIER_ONLY')
        r,s=self.carrier_period(key,sid)
        if r is None:
            return dict(state=s,cohort=None)
        candidate='HISTORY:'+self.c.h.cohort_month(r)
        require(any(u['anchor']==anchor and u['use']=='POSSIBLE_RELEASE_PLUS6_COHORT'
                    for u in self.roster.nodes.get(candidate,{}).get('uses',())),
                'DECLARED_RD_RELEASE_COHORT_ONLY')
        cells={f:self.report(key,sid,r,f) for f in FIELDS}
        if any(a['state'] in ('HELD_UNKNOWN','CACHE_GAP','REJECTED_NONRELIANCE') for a in cells.values()):
            return dict(state='HELD_UNRESOLVED_RD_TARGET_CARRIER',cohort=None,candidate_cohort=candidate,
                        reportperiod=r,target_carrier_cells=cells)
        return dict(state=s,cohort=candidate,reportperiod=r,cohort_cutoff=self._node(candidate)['asof_at'],
                    target_carrier_cells=cells)

    def rd_rows(self,key,sid):
        require(any(u['use']=='POSSIBLE_RELEASE_PLUS6_COHORT' for u in self.roster.nodes[key]['uses']),
                'DECLARED_RD_COHORT_ONLY')
        cut=self.c.h.aware(self._node(key)['asof_at'])
        if any(self._possible(r,cut) for r in self.unscoped[sid]):
            return dict(state='HELD_UNRESOLVED_REPORT_KEY',rows=())
        periods=self.possible_periods(key,sid)
        if not periods:
            return dict(state='SOURCE_NULL_PROVEN_NO_ARY_HISTORY' if sid in self.coverage else 'HELD_UNPROVED_ARY_HISTORY',rows=())
        rows=[]
        for rp in periods:
            cells={f:self.report(key,sid,rp,f) for f in FIELDS}
            ords={o for c in cells.values() for o in c['version_ordinals']}
            facts=[r['fact'] for r in self.rows[sid].get(rp,()) if r['ordinal'] in ords]
            labels={f['fiscalperiod'] for f in facts}
            rows.append(dict(reportperiod=rp,dimension='ARY',fiscalperiod=next(iter(labels)) if len(labels)==1 else None,
                             current_cohort_selection=('HISTORY:'+self.c.h.cohort_month(rp)==key),cells=cells))
        return dict(state='CONDITIONAL_ANNUAL_INPUT_ROWS',rows=tuple(rows))
