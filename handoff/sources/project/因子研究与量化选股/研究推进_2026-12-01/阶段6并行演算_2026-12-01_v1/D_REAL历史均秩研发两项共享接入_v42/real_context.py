"""True REAL supplied context. Reuses D38 cohort policy and D24/D23 math; no data I/O."""
from pathlib import Path
from decimal import Decimal,localcontext,ROUND_HALF_EVEN
import importlib.util,sys
H=Path(__file__).resolve().parent
p=H.parent/'D_历史截面均秩与RD两项共享上下文_v38/component.py'
s=importlib.util.spec_from_file_location('_D42_ACCEPTED_D38_POLICY',p);shared=importlib.util.module_from_spec(s);sys.modules[s.name]=shared;s.loader.exec_module(shared)
k=shared.k
VERSION='REAL_D22_ARY_HISTORICAL_COHORT_CONTEXT_42'
SPECS=shared.SPECS

def locator(cell):
    r=cell['source_ref']
    return 'D22:part%s:ordinal%s:%s'%(r['cache_source_part_index'],r['parquet_physical_ordinal'],cell['field'])

class RealFinancialContext(shared.Context):
    def __init__(self,index,snapshots,coverage,proof):
        # Deliberately no call to ARTIFICIAL Context constructor; no ID/origin rewriting.
        if proof.get('origin')!='REAL' or proof.get('input_kind')!='D22_1_ACCEPTED_PREPARED_ARY':
            raise ValueError('REAL_D22_TYPED_CONTEXT_REQUIRED')
        if not proof.get('coverage_evidence') or proof.get('fields')!=['revenue','revenueusd','rnd']:
            raise ValueError('EXPLICIT_INPUT_COVERAGE_AND_ROLE_EVIDENCE_REQUIRED')
        self.origin='REAL';self.index=index;self.snapshots=snapshots;self.coverage=coverage;self.proof=proof
        self.memo={};self.rd_memo={};self.dto=dict(origin='REAL',version=VERSION)
        for sid,c in coverage.items():
            if not sid.startswith('SHARADAR:')or str(int(sid[9:]))!=sid[9:]:raise ValueError('NATIVE_CLASS_ID_REQUIRED')
            if c.get('state')not in ['CONFIRMED_NATIVE_NONEMPTY_FULL_PROJECTION','CONFIRMED_SOURCE_ABSENCE','UNRESOLVED_CONTEXT']:raise ValueError('COVERAGE_REASON_REQUIRED_NOT_BARE_TRUE')

    def history(self,m,sid):
        key=(m,sid)
        if key in self.memo:return self.memo[key]
        snap=self.snapshot(m)
        if snap is None:return [],'HELD_MISSING_COHORT',[]
        c=self.coverage.get(sid)
        if c is None or c['state']=='UNRESOLVED_CONTEXT':return [],'HELD_UNRESOLVED_NATIVE_FINANCIAL_COVERAGE',[]
        if c['state']=='CONFIRMED_SOURCE_ABSENCE':return [],None,[]
        records=self.index.select(sid,snap['asof_at']);rows=[];refs=[]
        for row in k.wide(records):
            bad_report_key=False
            try:
                if k.month(row['reportperiod'])+6>m:continue
            except(ValueError,TypeError):
                # Retain unresolved key for carrier/OLS HELD; never mature it or fall back.
                bad_report_key=True
            row['_bad_report_key']=bad_report_key
            row['_context_reason']='HELD_UNRESOLVED_REPORT_KEY' if bad_report_key else None
            # source control-rejected versions never become an acceptable carrier merely by having a key.
            bad=[x['status']for x in row['cells'].values()if x['status'].startswith(('rejected_control','ambiguous_latest','unresolved_source_timing'))]
            if bad:row['_context_reason']='HELD_NATIVE_CONTROL_OR_VINTAGE_'+bad[0]
            row['_selected_locator']='D22:'+str(row['reportperiod'])
            rows.append(row)
            for field,cell in row['cells'].items():
                refs.append(dict(locator=cell['source_ref']['parquet_physical_ordinal'],typed_locator=locator(cell),field=field,reportperiod=row['reportperiod'],
                    clock=cell['assumed_available_at'],known_at=cell['assumed_available_at'],
                    status=cell['status'],quality_enum=cell['quality_enum'],domain=cell['quality_domain'],
                    source_ref=cell['source_ref'],currency_basis=cell['value_currency_basis'],
                    currency_snapshot=cell['currency_snapshot']))
        error='HELD_UNRESOLVED_REPORT_KEY' if any(r.get('_bad_report_key')for r in rows) else None
        if len(self.memo)>=128:self.memo.pop(next(iter(self.memo)))
        self.memo[key]=rows,error,refs
        return self.memo[key]

    def carrier(self,m,sid):
        rows,error,refs=self.history(m,sid)
        if error:return(None,error),refs
        row,state=k.carrier(rows,m)
        if row is not None and row['_context_reason']:state=row['_context_reason']
        return(row,state),[r for r in refs if row is not None and r['reportperiod']==row['reportperiod']]


def weighted_result(ctx,rank_parts,sid,m):
    if not isinstance(ctx,RealFinancialContext)or ctx.origin!='REAL':raise ValueError('REAL_CONTEXT_REQUIRED')
    (carrier,status),refs=ctx.carrier(m,sid)
    held=next((x[1]for x in rank_parts if x[1]),None)
    if held:return None,'HELD',held,carrier,refs,None
    value,state,reason=k.weighted_rank([x[0]for x in rank_parts],sid,status)
    with localcontext()as dc:
        dc.prec=80;dc.rounding=ROUND_HALF_EVEN
        raw=None if value is None else str(Decimal(value.numerator)/Decimal(value.denominator))
    return raw,state,reason,carrier,refs,None if value is None else str(value)
