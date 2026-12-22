"""Strict independent expectation path using frozen C field and C24 arithmetic."""
from decimal import localcontext, ROUND_HALF_EVEN
from fractions import Fraction

from adapter import CARRIER_NULL, CARRIER_UNPROVED, COHORT_UNPROVED, MEAN, RD, NATIVE, VERSION, own_at, require


class ProvenPanel:
    """The existing C reference panel remains the selector and history holder."""
    def __init__(self, panel, proof_book, independent, *, snapshot, origin):
        require(snapshot==proof_book.snapshot and origin==proof_book.origin,'ORACLE_WITNESS_SCOPE_MISMATCH')
        self.panel=panel
        self.proofs=proof_book
        self.independent=independent
        self.used={}

    def has_absence(self,node,sid,role):
        proof=self.proofs.find(sid,node,role,self.panel.cuts[node])
        if proof:
            self.used[(node,sid,role)]=proof.locator
        return proof is not None

    def carrier(self,node,sid):
        rp,state=self.panel.carrier(node,sid)
        if rp is None and state==CARRIER_UNPROVED and self.has_absence(node,sid,'CARRIER'):
            return None,CARRIER_NULL
        return rp,state

    def ranks(self,node,lag):
        p=self.panel
        require(own_at(p.cuts[lag])<own_at(p.cuts[node]),'INDEPENDENT_OWN_LAG_ASOF')
        estimates={}
        results={}
        for sid in p.members[node]:
            rows=[]
            carrier_states=[]
            for key in (node,lag):
                rp,why=self.carrier(key,sid)
                row=None if why else p.row(key,sid,rp,('revenueusd',))
                rows.append(row)
                carrier_states.append(why or p.math.structure(row))
            bad=next((s for s in carrier_states if s not in ('VALID_CARRIER',CARRIER_NULL)),None)
            if bad:
                results[sid]=dict(state='HELD',reason=bad)
                continue
            if CARRIER_NULL in carrier_states:
                results[sid]=dict(state='SOURCE_NULL',reason=CARRIER_NULL)
                continue
            cells=[r['cells']['revenueusd'] for r in rows]
            unresolved=next((cell for cell in cells if cell['state'] not in ('VALID','SOURCE_MISSING')),None)
            if unresolved:
                results[sid]=dict(state='HELD',reason='HELD_INPUT_'+unresolved['status']+':revenueusd')
                continue
            a,b=(c['value'] for c in cells)
            if a is None or b is None or a<=0 or b<=0:
                results[sid]=dict(state='SOURCE_NULL',reason='SOURCE_NULL_NONPOSITIVE_OR_MISSING_REVENUE')
            else:
                estimates[sid]=Fraction(a)/Fraction(b)
                results[sid]=dict(state='USABLE',reason=None)
        order=sorted(estimates,key=lambda s:(-estimates[s],int(s.split(':')[1])))
        return dict(zip(order,range(1,len(order)+1),strict=True)),results

    def current_set(self,node):
        p=self.panel
        c=self.independent
        values={}
        cases={}
        error=None
        for sid in p.members[node]:
            periods,err=p.supports(node,sid)
            if err:
                error=error or COHORT_UNPROVED
                continue
            current=[rp for rp in periods if c.month(rp)+6==c.month(node)]
            if len(current)>1:
                error=error or 'HELD_AMBIGUOUS_RD_COHORT'
                continue
            if not current:
                if not self.has_absence(node,sid,'RD_COHORT'):
                    error=error or COHORT_UNPROVED
                continue
            row=p.row(node,sid,current[0],NATIVE)
            fields=[row['cells'][f] for f in NATIVE]
            if p.math.structure(row)!='VALID_CARRIER':
                error=error or COHORT_UNPROVED
            elif any(f['state'] not in ('VALID','SOURCE_MISSING') for f in fields):
                error=error or 'HELD_UNKNOWN_RD_QUANTILE_POOL'
            elif all(f['value'] is not None and f['value']>0 for f in fields):
                cases[sid]=(current[0],None,None)
                with localcontext() as context:
                    context.prec=80
                    context.rounding=ROUND_HALF_EVEN
                    values[sid]=fields[1]['value']/fields[0]['value']
            else:
                cases[sid]=(current[0],None,'SOURCE_NULL_NONPOSITIVE_OR_MISSING_CURRENT_RD_INTENSITY')
        if error:
            return {},error
        if values:
            for sid,label in zip(values,p.math.scalar_bins(list(values.values())),strict=True):
                cases[sid]=(cases[sid][0],label,None)
        return cases,None

    def calculate(self,scope,coordinates):
        """Explicit strict candidate only; never accepts a diagnostic profile."""
        self.used.clear()
        rank={e['rank']:self.ranks(e['rank'],e['lag']) for e in scope['ranks']}
        rd={key:self.current_set(key) for key in scope['candidate_rd_cohorts']}
        rows=[self.output(scope,sid,source,rank,rd) for source,sid in coordinates]
        return rows,dict(profile=VERSION,absence_witnesses=[dict(node=k[0],native=k[1],role=k[2],locator=v)
                                                            for k,v in sorted(self.used.items())])

    def output(self,scope,sid,source,ranks,rds):
        p=self.panel
        c=self.independent
        k=scope['target_node']
        signal=scope['clock']
        def result(state,reason,value=None,**extra):
            return dict(period_id=scope['period'],security_id=sid,source_id=source,profile=VERSION,
                        signal_available_at=signal,latest_input_available_at=signal,
                        actual_available_at=None,actual_published_at=None,value_status=state,
                        reason=reason,expected=value,**extra)

        require(source in (MEAN,RD),'INDEPENDENT_EXACT_SOURCE')
        if sid not in p.members[k]:
            return result('HELD','HELD_OUTPUT_REFERENCE_MEMBERSHIP_UNRESOLVED')
        rp,why=self.carrier(k,sid)
        if source==MEAN:
            if any(any(x['state']=='HELD' for x in detail.values()) for _,detail in ranks.values()):
                return result('HELD','HELD_UNKNOWN_RANK_DISTRIBUTION')
            if why==CARRIER_NULL:
                return result('SOURCE_NULL',why)
            # This path keeps the frozen C weighting/target branch and the
            # strict marker. The only substituted earlier evidence is the rank map.
            old=c.output(p,scope,sid,source,ranks,{},strict=True)
            return dict(old,profile=VERSION)
        if why:
            return result('SOURCE_NULL' if why==CARRIER_NULL else 'HELD',why)
        row=p.row(k,sid,rp,NATIVE)
        if any(x['state'] not in ('VALID','SOURCE_MISSING') for x in row['cells'].values()):
            return result('HELD','HELD_UNRESOLVED_RD_TARGET_CARRIER',reportperiod=rp)
        structural=p.math.structure(row)
        if structural!='VALID_CARRIER':
            return result('HELD',structural,reportperiod=rp)
        cohort=c.node(c.month(rp)+6)
        bins,err=rds[cohort]
        if err:
            return result('HELD',err,reportperiod=rp,cohort=cohort)
        if sid not in bins:
            return result('SOURCE_NULL','ANNUAL_ROW_NOT_USABLE_IN_ORIGINAL_MODEL_COHORT_NO_LATE_RECOHORT',
                          reportperiod=rp,cohort=cohort)
        report, tercile, state=bins[sid]
        if report!=rp:
            return result('HELD','COHORT_REPORT_CARRIER_MISMATCH',reportperiod=rp,cohort=cohort)
        if state or tercile!=3:
            return result('SOURCE_NULL',state or 'NOT_TOP_ANNUAL_COHORT_TERCILE',reportperiod=rp,cohort=cohort)
        periods,err=p.supports(cohort,sid)
        if err:
            return result('HELD',err,reportperiod=rp,cohort=cohort)
        history=[p.row(cohort,sid,x) for x in periods if c.month(x)+6<=c.month(cohort)]
        calc=p.math.rd_case(history,dict(reportperiod=rp))
        if calc['value'] is None:
            return result('HELD' if calc['state'].startswith('HELD') else 'SOURCE_NULL',calc['state'],
                          reportperiod=rp,cohort=cohort,diagnostic=calc)
        from datetime import date
        touched=[x for annual in calc['annual_inputs'] for x in annual['input_cells']]
        notes=[n['ref'] for n in p.notices.get(sid,()) if n['at'] is not None and n['at']<=own_at(signal)
               and any(x['filing_date'] and date.fromisoformat(x['filing_date'])<n['filing'] for x in touched)]
        if notes:
            return result('HELD','HELD_CURRENT_NONRELIANCE_SCOPE_OF_CARRIED_INPUT',reportperiod=rp,
                          cohort=cohort,notice_locators=sorted(notes))
        return result('FINITE',None,calc['value'],reportperiod=rp,cohort=cohort,diagnostic=calc)
