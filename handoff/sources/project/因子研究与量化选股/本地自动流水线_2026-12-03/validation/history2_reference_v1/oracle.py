"""Select report cells from immutable tapes, then evaluate the independent History2 equations."""
from bisect import bisect_right
from collections import Counter,defaultdict
from datetime import date,datetime
from decimal import Decimal,localcontext,ROUND_HALF_EVEN
from fractions import Fraction
import re
from zoneinfo import ZoneInfo

from prespec import need

FIELDS=('revenue','revenueusd','rnd')
BOUND='BOUND_CANDIDATE_CLOCKED'
NY=ZoneInfo('America/New_York')


def clock(t):
    if t is None:
        return None
    value=datetime.fromisoformat(t) if isinstance(t,str) else t
    need(value.utcoffset() is not None,'EXPLICIT_TIME_ZONE')
    return value


def month(x):
    if len(x)==14 and x.startswith('HISTORY:'):
        y,m=int(x[8:12]),int(x[12:14])
    else:
        y,m=int(x[:4]),int(x[5:7])
    return 12*y+m-1


def node(m):
    y,z=divmod(m,12)
    return f'HISTORY:{y:04d}{z+1:02d}'


def visible(r,cut):
    return r['at']<=cut if r['at'] is not None else (r['filing'] is None or r['filing']<=cut.date())


def raw_quality(value,parse,domain):
    if type(parse) is not int or type(domain) is not int or parse<0 or domain<0:
        return None,'HELD_UNKNOWN','UNPROVED_PARSE_OR_DOMAIN'
    if domain or parse>=4:
        return None,'REJECTED_QUALITY','FIELD_PARSE_OR_DOMAIN_REJECTION'
    if parse in (1,2,3):
        return (None,'SOURCE_MISSING','EXPLICIT_SOURCE_NULL') if value is None else (
            None,'HELD_UNKNOWN','FIELD_VALUE_PARSE_CONTRADICTION')
    return (value,'VALID','DECIMAL256_SOURCE_VALUE') if isinstance(value,Decimal) and value.is_finite() else (
        None,'HELD_UNKNOWN','VALID_FIELD_LACKS_FINITE_DECIMAL')


def qualified_notices(notes,days,closes):
    result=defaultdict(list)
    for r in notes:
        sid=r['snapshot_notice_native_id']
        if not sid:
            continue
        source=r['source_fields']
        try:
            d=date.fromisoformat(source.get('filing_date'))
        except (TypeError,ValueError):
            d=None
        j=bisect_right(days,d) if d is not None else len(days)
        result[sid].append(dict(filing=d,at=closes[j] if j<len(days) else None,
                                ref='D55:NOTICE:'+str(r['source_csv_record_number'])))
    return result


class Panel:
    def __init__(self,index,axis,notices,math):
        self.data=defaultdict(lambda:defaultdict(list))
        self.unknown=defaultdict(lambda:defaultdict(list))
        self.unscoped=defaultdict(list)
        self.notices=notices
        self.math=math
        self.index=index
        ids=[f'SHARADAR:{int(n)}' for n in axis['native']]
        need(len(ids)==len(set(ids))==21052 and axis['state'].shape==(19,21052),'EXACT_FULL_SECURITY_AXIS')
        self.members={}
        self.qual={}
        self.cuts={}
        for key,doc in index['nodes'].items():
            state=list(map(int,axis['state'][doc['matrix_row']]))
            lookup=dict(zip(ids,state,strict=True))
            need(Counter(state)=={index['state_codes'][k]:n for k,n in doc['census'].items()},
                 'MATRIX_THREE_STATE_CENSUS')
            self.members[key]=[s for s in ids if lookup[s]==index['state_codes']['ELIGIBLE']]
            self.qual[key]=lookup
            self.cuts[key]=clock(doc['node']['asof_at'])
        delay=list(map(int,axis['state'][index['delayed']['matrix_row']]))
        need({sid for sid,k in zip(ids,delay,strict=True) if k==index['state_codes']['ELIGIBLE']}==set(index['output_ids']),
             'EXACT_DELAYED_TARGET_ROSTER')

    def supports(self,key,sid):
        cut=self.cuts[key]
        if any(visible(r,cut) for r in self.unscoped.get(sid,())):
            return [],'HELD_UNRESOLVED_REPORT_KEY'
        row=self.data.get(sid,{})
        bad=self.unknown.get(sid,{})
        periods=sorted(rp for rp in row.keys()|bad.keys()
                       if any(visible(r,cut) for r in (*row.get(rp,()),*bad.get(rp,()))))
        return periods,None

    def carrier(self,key,sid):
        periods,error=self.supports(key,sid)
        viable=[rp for rp in periods if 6<=month(key)-month(rp)<=17]
        return (viable[-1],None) if viable else (None,error or 'HELD_UNPROVED_ARY_HISTORY')

    def select(self,key,sid,rp,field):
        cut=self.cuts[key]
        rows=self.data.get(sid,{}).get(rp,())
        uncertain=[r for r in (*self.unknown.get(sid,{}).get(rp,()),*self.unscoped.get(sid,())) if visible(r,cut)]
        selected=[]
        known=[r for r in rows if r['at'] is not None and r['at']<=cut]
        if known:
            highest=max(r['filing'] for r in known)
            selected=[r for r in known if r['filing']==highest]
        untimed=[r for r in rows if r['at'] is None and visible(r,cut)]
        when=max((r['at'] for r in selected),default=None)
        notes=[]
        raw=None
        qualified=[r for r in known if r['bind']==BOUND]
        if uncertain:
            state,reason,used,when='HELD_UNKNOWN','UNRESOLVED_NATIVE_REPORT_CANDIDATE',uncertain,None
        elif untimed:
            state,reason,used='HELD_UNKNOWN','UNRESOLVED_NATIVE_REPORT_CONTEXT_OR_CLOCK',selected+untimed
        elif len({r['currency'] for r in qualified})>1:
            state,reason,used='HELD_UNKNOWN','CROSS_VINTAGE_SNAPSHOT_CURRENCY_CONFLICT',selected
        elif len({r['fiscal'] for r in qualified})>1:
            state,reason,used='HELD_UNKNOWN','VISIBLE_FISCAL_PERIOD_LABEL_CONFLICT',selected
        elif len(selected)>1:
            state,reason,used='HELD_UNKNOWN','AMBIGUOUS_LATEST_FILING',selected
        elif not selected:
            state,reason,used='CACHE_GAP','NO_VISIBLE_NATIVE_FIELD_VINTAGE',[]
        else:
            r,=selected
            used=selected
            raw,state,reason=r['fields'][field] if r['bind']==BOUND else (None,'HELD_UNKNOWN',r['bind'])
            if raw is not None:
                notes=[n for n in self.notices.get(sid,()) if n['at'] is not None and n['at']<=cut
                       and n['filing']>r['filing']]
                if notes:
                    raw,state,reason=None,'HELD_UNKNOWN','DEPENDENT_NONRELIANCE_SCOPE_REVIEW'
                    when=max(when,*(n['at'] for n in notes))
            uncertain_notice=[n for n in self.notices.get(sid,()) if n['at'] is None and
                (n['filing'] is None or r['filing']<n['filing']<cut.astimezone(NY).date())]
            if uncertain_notice:
                raw,state,reason,when=None,'HELD_UNKNOWN',('UNRESOLVED_NONRELIANCE_FILING_DAY'
                    if any(n['filing'] is None for n in uncertain_notice)
                    else 'UNRESOLVED_NONRELIANCE_NEXT_SESSION_CLOCK'),None
                notes+=uncertain_notice
        chosen=used[0] if len(used)==1 else None
        labels={r['fiscal'] for r in used if r.get('fiscal') is not None}
        status={'VALID':'valid_native_fact','SOURCE_MISSING':'missing_source',
                'REJECTED_QUALITY':'rejected_field_quality_'+reason}.get(state,
                'dependent_nonreliance_scope_review' if reason=='DEPENDENT_NONRELIANCE_SCOPE_REVIEW' else 'HELD_PROVIDER_'+reason)
        loc='|'.join(f'D73:{r["part"]}:{r["ordinal"]}:{field}' for r in sorted(used,key=lambda v:v['ordinal']))
        return dict(value=raw,state=state,reason=reason,status=status,reportperiod=rp,
                    field=field,assumed_available_at=when.isoformat() if when else None,
                    fiscal=next(iter(labels)) if len(labels)==1 else '',
                    filing_date=max((str(r['filing']) for r in used if r['filing']),default=None),
                    source_ref=dict(parquet_physical_ordinal=loc or f'D81:{key}:{sid}:{rp}:{field}:{reason}',
                                    cache_source_part_index='D73_PREPARED_PART'),
                    ordinals=[r['ordinal'] for r in used],notice_locators=sorted(n['ref'] for n in notes),
                    role='OFFICIAL_USD_SCALE_0' if field=='revenueusd' else 'NATIVE_SAME_REPORT_CURRENCY_SCALE_0',
                    currency='USD' if field=='revenueusd' else chosen.get('currency') if chosen else None,
                    cutoff=cut.isoformat(),quality_enum=chosen.get('quality',{}).get(field) if chosen else None,
                    quality_domain=chosen.get('quality',{}).get('domain__'+field) if chosen else None)

    def row(self,k,sid,rp,fields=FIELDS):
        cells={f:self.select(k,sid,rp,f) for f in fields}
        if all(f in cells and cells[f]['state']=='VALID' for f in ('revenue','rnd')):
            a,b=cells['revenue'],cells['rnd']
            if (len(a['ordinals'])!=1 or a['ordinals']!=b['ordinals'] or not a['currency']
                    or a['currency']!=b['currency'] or a['assumed_available_at']!=b['assumed_available_at']):
                for f in ('revenue','rnd'):
                    cells[f].update(value=None,state='HELD_UNKNOWN',reason='UNRESOLVED_RD_NATIVE_SAME_REPORT_VINTAGE_UNIT_PROOF',
                                    status='HELD_PROVIDER_UNRESOLVED_RD_NATIVE_SAME_REPORT_VINTAGE_UNIT_PROOF')
        label={r['fiscal'] for r in cells.values() if r['fiscal']}
        return dict(reportperiod=rp,fiscalperiod=next(iter(label)) if len(label)==1 else '',
                    dimension='ARY',security_id=sid,cells=cells)


def rank_cohort(panel,now,then):
    need(panel.cuts[then]<panel.cuts[now],'OWN_LAG_LOOKAHEAD')
    values={}
    details={}
    for sid in panel.members[now]:
        x,y=panel.carrier(now,sid),panel.carrier(then,sid)
        errors=[]
        cells=[]
        for key,(rp,error) in ((now,x),(then,y)):
            if error:
                errors.append(error)
            else:
                row=panel.row(key,sid,rp,('revenueusd',))
                cell=row['cells']['revenueusd']
                cells.append(cell)
                state=panel.math.structure(row)
                if state!='VALID_CARRIER':
                    errors.append(state)
                elif cell['state'] not in ('VALID','SOURCE_MISSING'):
                    errors.append('HELD_INPUT_'+cell['status']+':revenueusd')
        if errors:
            details[sid]=dict(state='HELD',reason=errors[0],cells=cells)
        elif any(c['value'] is None or c['value']<=0 for c in cells):
            details[sid]=dict(state='SOURCE_NULL',reason='SOURCE_NULL_NONPOSITIVE_OR_MISSING_REVENUE',cells=cells)
        else:
            values[sid]=Fraction(cells[0]['value'])/Fraction(cells[1]['value'])
            details[sid]=dict(state='USABLE',reason=None,cells=cells)
    ranks={sid:i for i,sid in enumerate(sorted(values,key=lambda s:(-values[s],int(s.split(':')[1]))),1)}
    return ranks,details


def rd_cohort(panel,key):
    m=month(key)
    values={}
    details={}
    first_error=None
    for sid in panel.members[key]:
        periods,error=panel.supports(key,sid)
        rps=[r for r in periods if month(r)+6==m]
        if error or not periods:
            rec=dict(state='HELD',reason=error or 'HELD_UNPROVED_ARY_HISTORY',rows=[])
            first_error=first_error or 'HELD_UNKNOWN_RD_COHORT'
        elif len(rps)>1:
            rec=dict(state='HELD',reason='HELD_DUPLICATE_ANNUAL_COHORT_ROWS',rows=[])
            first_error=first_error or 'HELD_AMBIGUOUS_RD_COHORT'
        elif not rps:
            rec=dict(state='EXCLUDED',reason='NO_VISIBLE_REPORT_FOR_ORIGINAL_RD_COHORT_CONDITIONAL',rows=[])
        else:
            rp=rps[0]
            current=panel.row(key,sid,rp)
            fields=[current['cells'][f] for f in ('revenue','rnd')]
            strict_structure=panel.math.structure(current)
            conditioned=panel.math.structure(dict(current,cells={f:current['cells'][f] for f in ('revenue','rnd')}))
            if strict_structure!='VALID_CARRIER':
                first_error=first_error or 'HELD_UNKNOWN_RD_COHORT'
            if conditioned!='VALID_CARRIER' or any(c['state'] not in ('VALID','SOURCE_MISSING') for c in fields):
                rec=dict(state='HELD',reason='HELD_CURRENT_RD_INTENSITY_INPUT',rows=[current])
                first_error=first_error or 'HELD_UNKNOWN_RD_QUANTILE_POOL'
            elif any(c['value'] is None or c['value']<=0 for c in fields):
                rec=dict(state='SOURCE_NULL',reason='SOURCE_NULL_NONPOSITIVE_OR_MISSING_CURRENT_RD_INTENSITY',rows=[current])
            else:
                with localcontext() as ctx:
                    ctx.prec=80
                    ctx.rounding=ROUND_HALF_EVEN
                    values[sid]=fields[1]['value']/fields[0]['value']
                rec=dict(state='USABLE',reason=None,rows=[current])
        details[sid]=rec
    labels=dict(zip(values,panel.math.scalar_bins(list(values.values())),strict=True))
    return labels,details,first_error


def output(panel,scope,sid,source,ranks,rds,strict):
    k=scope['target_node']
    sig=scope['clock']
    def finish(state,reason,value=None,**kw):
        return dict(source_id=source,period_id=scope['period'],security_id=sid,signal_available_at=sig,
                    latest_input_available_at=sig,actual_available_at=None,actual_published_at=None,
                    value_status=state,reason=reason,expected=value,**kw)
    if sid not in panel.members[k]:
        return finish('HELD','HELD_OUTPUT_REFERENCE_MEMBERSHIP_UNRESOLVED')
    rp,err=panel.carrier(k,sid)
    if source.endswith(':MeanRankRevGrowth'):
        slots=[ranks[a['rank']] for a in scope['ranks']]
        own_ranks=[v[0].get(sid) for v in slots]
        diagnostics=dict(historical_ranks=own_ranks,own_nodes=scope['ranks'],rank_carrier_report=rp)
        if strict and any(any(z['state']=='HELD' for z in v[1].values()) for v in slots):
            return finish('HELD','HELD_UNKNOWN_RANK_DISTRIBUTION',**diagnostics)
        if err:
            return finish('HELD',err,**diagnostics)
        r=panel.row(k,sid,rp,('revenueusd',))
        structural=panel.math.structure(r)
        if structural!='VALID_CARRIER':
            return finish('HELD',structural,**diagnostics)
        if any(t is None for t in own_ranks):
            for edge,(_,detail) in zip(scope['ranks'],slots,strict=True):
                u=detail.get(sid)
                if not strict and panel.qual[edge['rank']][sid]==panel.index['state_codes']['UNKNOWN']:
                    return finish('HELD','HELD_TARGET_OWN_RANK_QUALIFICATION',**diagnostics)
                if u and u['state']=='HELD':
                    return finish('HELD',u['reason'],**diagnostics)
            return finish('SOURCE_NULL','MISSING_ONE_OF_FIVE_HISTORICAL_RANKS',**diagnostics)
        rank=Fraction(sum(w*r for w,r in zip((5,4,3,2,1),own_ranks,strict=True)),15)
        return finish('FINITE',None,str(rank),**diagnostics)
    if err:
        return finish('HELD',err)
    target=panel.row(k,sid,rp)
    if any(c['state'] in ('HELD_UNKNOWN','CACHE_GAP','REJECTED_NONRELIANCE') for c in target['cells'].values()):
        return finish('HELD','HELD_UNRESOLVED_RD_TARGET_CARRIER',reportperiod=rp)
    st=panel.math.structure(target)
    if st!='VALID_CARRIER':
        return finish('HELD',st,reportperiod=rp)
    coh=node(month(rp)+6)
    bins,details,reason=rds[coh]
    d=details.get(sid)
    if strict and reason:
        return finish('HELD',reason,reportperiod=rp,cohort=coh)
    if sid not in bins:
        if not strict and panel.qual[coh][sid]==panel.index['state_codes']['UNKNOWN']:
            return finish('HELD','HELD_TARGET_OWN_RD_COHORT_QUALIFICATION',reportperiod=rp,cohort=coh)
        if not strict and d and d['state'] in ('HELD','SOURCE_NULL'):
            return finish(d['state'],d['reason'],reportperiod=rp,cohort=coh)
        return finish('SOURCE_NULL','ANNUAL_ROW_NOT_USABLE_IN_ORIGINAL_MODEL_COHORT_NO_LATE_RECOHORT',
                      reportperiod=rp,cohort=coh)
    if bins[sid]!=3:
        return finish('SOURCE_NULL','NOT_TOP_ANNUAL_COHORT_TERCILE',reportperiod=rp,cohort=coh,tercile=bins[sid])
    periods,error=panel.supports(coh,sid)
    if error:
        return finish('HELD',error,reportperiod=rp,cohort=coh)
    rows=[panel.row(coh,sid,r) for r in periods if month(r)+6<=month(coh)]
    outcome=panel.math.rd_case(rows,dict(reportperiod=rp))
    if outcome['value'] is None:
        return finish('HELD' if outcome['state'].startswith('HELD') else 'SOURCE_NULL',outcome['state'],
                      reportperiod=rp,cohort=coh,diagnostic=outcome)
    touched=[c for a in outcome['annual_inputs'] for c in a['input_cells']]
    known=[n for n in panel.notices.get(sid,()) if n['at'] is not None and n['at']<=clock(sig)
           and any(c['filing_date'] and date.fromisoformat(c['filing_date'])<n['filing'] for c in touched)]
    if known:
        return finish('HELD','HELD_CURRENT_NONRELIANCE_SCOPE_OF_CARRIED_INPUT',reportperiod=rp,cohort=coh,
                      notice_locators=sorted(n['ref'] for n in known))
    return finish('FINITE',None,outcome['value'],reportperiod=rp,cohort=coh,diagnostic=outcome)
