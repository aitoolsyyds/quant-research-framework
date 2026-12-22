"""D83 native annual supply DTO for the accepted History2 arithmetic and C68 envelope."""
import ast
import calendar
from collections import OrderedDict
from datetime import date,datetime
from decimal import Decimal,localcontext,ROUND_HALF_EVEN
from fractions import Fraction
import hashlib
import re
from pathlib import Path
from types import SimpleNamespace
import collections

import numpy as np
import pandas as pd

from make_plan import MEAN,RD,SOURCES

FIELDS=('revenue','revenueusd','rnd')


def require(flag,reason):
    if not flag:
        raise ValueError(reason)


def code(pin):
    p=Path(pin['path'])
    raw=p.read_bytes()
    require(len(raw)==pin['bytes'] and hashlib.sha256(raw).hexdigest()==pin['sha256'],'PUBLIC_CODE_PIN')
    return ast.parse(raw,filename=str(p))


def selected(tree, names, env, path):
    xs=[n for n in tree if isinstance(n,ast.FunctionDef) and n.name in names]
    require({n.name for n in xs}==set(names),'EXACT_ORIGINAL_FUNCTION_SET')
    exec(compile(ast.Module(body=xs,type_ignores=[]),path,'exec'),env)
    return SimpleNamespace(**{n:env[n] for n in names})


def literal(tree,name):
    x=next(a for a in tree.body if isinstance(a,ast.Assign) and any(isinstance(t,ast.Name) and t.id==name for t in a.targets))
    return ast.literal_eval(x.value)


def history_components(bindings):
    p=bindings['rd_policy']
    rd={}
    exec(compile(code(p),p['path'],'exec'),rd)
    p=bindings['predictors']
    tree=code(p)
    ns=dict(D=Decimal,F=Fraction,rd=SimpleNamespace(**rd),date=date,calendar=calendar,collections=collections,
            pd=pd,np=np,localcontext=localcontext,ROUND_HALF_EVEN=ROUND_HALF_EVEN)
    wanted=('month','period','date_end','structure','carrier','cell_value','refs','rank_cohort','weighted_rank',
            'ratio_current','rd_case','rd_cohort','carried_notice_reason')
    k=selected(tree.body,wanted,ns,p['path'])
    p=bindings['context']
    context=code(p)
    d38=next(n for n in context.body if isinstance(n,ast.ClassDef) and n.name=='Context')
    _rd=selected(d38.body,('_rdcohort',),dict(k=k),p['path'])._rdcohort
    mm=selected(context.body,('month',),dict(re=re,date=date),p['path']).month
    specs=dict(SOURCE=literal(context,'SOURCE'),SPECS=literal(context,'SPECS'),month=mm,k=k)
    p=bindings['orchestrator']
    orchestration=code(p)
    sup=next(n for n in orchestration.body if isinstance(n,ast.ClassDef) and n.name=='Prepared')
    functions=selected([*orchestration.body,*sup.body],('aware','latest','known_before','affected_notice','_historical'),
           dict(datetime=datetime,date=date,Decimal=Decimal,ROUND_HALF_EVEN=ROUND_HALF_EVEN,
                localcontext=localcontext,MEAN=MEAN,history_module=lambda:SimpleNamespace(k=k)),p['path'])
    return SimpleNamespace(k=k,h=SimpleNamespace(**specs),rd_receipt=_rd,run=functions._historical,
                           clock=functions.aware,latest=functions.latest)


class Supply:
    """Own-node contexts for actual provider reports. No synthetic constructor or I/O."""
    def __init__(self, provider, math, anchor, source, period):
        self.p,self.math,self.anchor,self.source=provider,math,anchor,source
        self.month=math.k.month
        self.ranks_by_month={self.month(x['rank'].split(':')[1][:4]+'-'+x['rank'][-2:]+'-01'):x for x in anchor['ranks']}
        self.rank_memo={}
        self.memo=OrderedDict()
        self.rd_memo={}
        self.period=period
        self.notices={sid:[dict(locator=r['locator'],filing_date=r['filing_day'].isoformat(),known_at=r['available_at'])
                         for r in rows] for sid,rows in provider.scope_notices.items()}
        self.qa={}

    def _key(self,m):
        return 'HISTORY:'+self.math.k.period(m)

    def snapshot(self,m):
        q=self.p.roster.nodes.get(self._key(m))
        return q and dict(asof_at=q['node']['asof_at'],model_at=q['node']['known_at_model'])

    def pool(self,m):
        z=self.snapshot(m)
        if z is None:
            return (), 'HELD_MISSING_COHORT', []
        key=self._key(m)
        members=self.p.roster.members(key)
        census=self.p.roster.nodes[key]['counts']
        require(len(members)==len(set(members))==census['ELIGIBLE'] and
                sum(census.values())==len(self.p.roster.positions),'OWN_NODE_FULL_CONDITIONAL_ELIGIBLE_POOL')
        return members,None,[z['model_at'],z['asof_at']]

    def _row(self,key,sid,rp,cells,fiscal=None):
        indexed={v['ordinal']:v for v in self.p.rows.get(sid,{}).get(rp,())}
        label=set()
        wrapped={}
        refs=[]
        for field,cell in cells.items():
            ords=cell['version_ordinals']
            pieces=[indexed[o] for o in ords if o in indexed]
            label.update(r['fact']['fiscalperiod'] for r in pieces)
            orig=cell['state']
            if orig=='VALID':
                require(cell['origin']==self.p.roster.origin and cell['scale_power10']==0
                        and isinstance(cell['value'],Decimal) and cell['value'].is_finite()
                        and (cell['currency']=='USD' if field=='revenueusd' else
                             cell['currency'] is not None and cell['currency']==cell['reporting_currency']),
                        'EXACT_EXISTING_PROVIDER_FIELD_CONTRACT')
                status='valid_native_fact'
            elif orig=='SOURCE_MISSING':
                status='missing_source'
            elif orig=='REJECTED_QUALITY':
                status='rejected_field_quality_'+cell['reason']
            elif orig=='REJECTED_NONRELIANCE' or cell['reason']=='DEPENDENT_NONRELIANCE_SCOPE_REVIEW':
                status='dependent_nonreliance_scope_review'
            else:
                status='HELD_PROVIDER_'+cell['reason']
            filing=max((r['filing'].isoformat() for r in pieces if r['filing'] is not None),default=None)
            paths=[f'D73:{part}:{ord_}:{field}' for part,ord_ in zip(cell['source_parts'],ords,strict=True)]
            locator=paths[0] if len(paths)==1 else '|'.join(paths)
            if not locator:
                locator=f'D81:{key}:{sid}:{rp}:{field}:{cell["reason"]}'
            wrapped[field]=dict(value=cell['value'],status=status,
                source_ref=dict(parquet_physical_ordinal=locator,cache_source_part_index='D73_PREPARED_PART',
                                actual_physical_ordinals=ords,source_parts=cell['source_parts']),
                assumed_available_at=cell['selection_clock'],filing_date=filing,
                quality_enum=pieces[0]['quality'].get(field) if len(pieces)==1 else None,
                quality_domain=pieces[0]['quality'].get('domain__'+field) if len(pieces)==1 else None,
                original_quality_detail=cell['reason'])
            refs.append(dict(locator=locator,field=field,clock=cell['selection_clock'],
                known_at=cell['selection_clock'],notice_locators=cell['notice_locators'],
                reportperiod=rp.isoformat(),status=status))
        if fiscal is None:
            fiscal=next(iter(label)) if len(label)==1 else ''
        return dict(security_id=sid,reportperiod=rp.isoformat(),dimension='ARY',fiscalperiod=fiscal or '',cells=wrapped),refs

    def _candidate(self,key,sid,rp,state,cells=None,fields=None):
        if rp is None:
            return (None,state),[]
        if cells is None:
            cells={f:self.p.report(key,sid,rp,f) for f in fields}
        row,refs=self._row(key,sid,rp,cells)
        status=self.math.k.structure(row)
        return (row,status),refs

    def carrier(self,m,sid):
        key=self._key(m)
        if self.source==RD and m==self.month(self.period[:4]+'-'+self.period[4:]+'-01'):
            release=self.p.release_cohort(self.period,key,sid)
            if release['cohort'] is None:
                if 'reportperiod' not in release:
                    return (None,release['state']),[]
                row,refs=self._row(key,sid,release['reportperiod'],release['target_carrier_cells'])
                return (row,release['state']),refs
            require(release['cohort'] in self.anchor['candidate_rd_cohorts'],'EXACT_DECLARED_RD_TARGET_COHORT')
            return self._candidate(key,sid,release['reportperiod'],release['state'],release['target_carrier_cells'])
        rp,state=self.p.carrier_period(key,sid)
        return self._candidate(key,sid,rp,state,fields=('revenueusd',) if self.source==MEAN else FIELDS)

    def ranks(self,m):
        if m in self.rank_memo:
            return self.rank_memo[m]
        link=self.ranks_by_month[m]
        rank,lag=link['rank'],link['lag']
        now=self.snapshot(m)
        before=self.snapshot(m-12)
        pool,error,times=self.pool(m)
        if error or before is None or self.math.clock(before['asof_at'])>self.math.clock(now['asof_at']):
            result={},error or 'HELD_LAG_SNAPSHOT_AFTER_RANK_ASOF',[],times
        else:
            d1,d2,refs={},{},[]
            for sid in pool:
                cells=self.p.rank_pair(rank,lag,sid)
                for item,which in zip(cells,(d1,d2),strict=True):
                    rp=item['carrier']
                    active={'revenueusd':item['cell']} if rp is not None else None
                    row,w=self._candidate(item['node'],sid,rp,item['status'],active)
                    which[sid]=row
                    refs.extend(w)
            ranks=self.math.k.rank_cohort(d1,d2,pool)
            count=collections.Counter(r['state'] for r in ranks.values())
            self.qa[rank]=dict(reference_eligible=len(pool),rank_cases=dict(count),lag=lag,
                               node_qualification=self.p.roster.nodes[rank]['counts'])
            error='HELD_UNKNOWN_RANK_DISTRIBUTION' if count['HELD'] else None
            result=ranks,error,refs,times+[before['model_at'],before['asof_at']]
        self.rank_memo[m]=result
        return result

    def history(self,m,sid):
        key=self._key(m)
        memo=(m,sid)
        if memo in self.memo:
            self.memo.move_to_end(memo)
            return self.memo[memo]
        packet=self.p.rd_rows(key,sid)
        rows=[]
        refs=[]
        if packet['state'].startswith('HELD'):
            return [],packet['state'],[]
        for r in packet['rows']:
            rp=r['reportperiod']
            if self.month(rp)+6>m:
                continue
            row,checked=self._row(key,sid,rp,r['cells'],r['fiscalperiod'])
            row['_context_reason']=None
            rows.append(row)
            refs.extend(checked)
        if len(self.memo)>=128:
            self.memo.popitem(last=False)
        self.memo[memo]=(rows,None,refs)
        return self.memo[memo]

    def rdcohort(self,m):
        key=self._key(m)
        require(key in self.anchor['candidate_rd_cohorts'],'EXACT_DECLARED_RD_COHORT')
        if m not in self.rd_memo:
            self.rd_memo[m]=self.math.rd_receipt(self,m)
            self.qa[key]=dict(rd_reference_eligible=len(self.p.roster.members(key)),
                              node_qualification=self.p.roster.nodes[key]['counts'],
                              cohort_state=self.rd_memo[m][1])
            self.memo.clear()
        return self.rd_memo[m]


class FeatureEnvelope:
    def __init__(self,ctx,math,origin):
        self.history=ctx
        self.h=math.h
        self.origin=origin

    def _base(self,source,period,signal,sid):
        project,unit=self.h.SPECS[source]
        return dict(origin=self.origin,context_version='D83_PROVIDER_TO_C68_HISTORICAL',source_id=source,
            source_version=self.h.SOURCE,project_version=project,unit_basis=unit,value_kind='decimal80_text',
            period_id=period,period_convention='YYYYMM',security_id=sid,signal_available_at=signal,
            actual_published_at=None,actual_available_at=None,raw_value=None,raw_exact_rational_diagnostic=None,
            input_locators=[],latest_input_available_at=None)


def delayed_output_set(provider, anchor):
    n=anchor['delayed_node']
    ix=provider.roster.days[n['date_key']]
    n_clock=n['known_at_model']
    require(n_clock==anchor['signal'] and n['actual_available_at'] is n['actual_published_at'] is None,
            'EXACT_D63_DELAYED_QUALIFICATION_CLOCK')
    require(int(np.count_nonzero(provider.roster.state[ix]==1))==anchor['delayed_eligible_count'],
            'EXACT_D63_DELAYED_QUALIFICATION_CENSUS')
    return {sid for sid in anchor['output_ids'] if provider.roster.state[ix,provider.roster.positions[sid]]==1}


def calculate(provider,plan,math,qualified=delayed_output_set,checkpoint=None):
    """Exactly bound schedules. One anchor and source's temporary context at a time."""
    output=[]
    evidence={}
    for period,anchor in plan['anchors'].items():
        qualified_ids=qualified(provider,anchor)
        require(set(qualified_ids)<=set(anchor['output_ids']),'NO_TARGET_EXPANSION')
        for source in SOURCES:
            ctx=Supply(provider,math,anchor,source,period)
            facade=FeatureEnvelope(ctx,math,provider.roster.origin)
            reference=set(provider.roster.members(anchor['target_node']))
            request_ids=[s for s in anchor['output_ids'] if s in qualified_ids and s in reference]
            target=dict(period_id=period,signal_available_at=anchor['signal'],output_members=request_ids)
            part=math.run(facade,source,target,anchor['signal']) if request_ids else []
            for sid in (s for s in anchor['output_ids'] if s not in request_ids):
                reason='HELD_DELAYED_OUTPUT_QUALIFICATION' if sid not in qualified_ids else 'HELD_OUTPUT_REFERENCE_MEMBERSHIP_UNRESOLVED'
                part.append(dict(facade._base(source,period,anchor['signal'],sid),value_status='HELD',reason=reason,
                                 latest_input_available_at=anchor['signal'],diagnostic={}))
            output.extend(part)
            evidence[period+':'+source]=ctx.qa
        if checkpoint is not None:
            checkpoint(period,output)
    key=lambda x:(x['period_id'],x['source_id'],x['security_id'],x['signal_available_at'])
    expect={key(k) for k in plan['target_keys']}
    require(len(expect)==len(output) and {key(k) for k in output}==expect,'EXACT_PREDECLARED_OUTPUT_KEYS')
    return output,evidence
