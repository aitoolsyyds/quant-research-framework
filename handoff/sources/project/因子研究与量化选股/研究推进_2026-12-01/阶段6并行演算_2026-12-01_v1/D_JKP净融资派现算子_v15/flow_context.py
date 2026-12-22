"""Cached-fact numerical project adapter; never reads source tables."""
import re,sys
from pathlib import Path
from fractions import Fraction
sys.dont_write_bytecode=True
sys.path.append(str(Path(__file__).resolve().parent.parent/'D_JKP共享余额算子_v5'))
from context_v5_1 import PurposeContext as BalanceContext,merge
from operators_v5_1 import InputIssue
FLOWS={'cor','revenue','gp','ebit','ebitda','ebt','intexp','rnd','taxexp','ncfcommon','ncfdebt','ncfdiv'}
def fiscal_key(label,month):
    m=re.fullmatch(r'(\d{4})-Q([1-4])',label)
    if not m:raise ValueError('ARQ_REQUIRES_EXACT_FISCAL_QUARTER')
    y,q=map(int,m.groups());return 4*y+q,((month%12+1)+3*(4-q)-1)%12+1,q

def strict_four_quarters(records,labels):
    """Add only ARQ flows. Original source Q4 YTD fallback deliberately unsupported."""
    result={m:dict(row)for m,row in records.items()}; audits=[]
    keys={m:fiscal_key(labels[m],m)for m in records}
    for month,row in records.items():
        index,fyr,q=keys[month]; available=[m for m in sorted(records)if m<=month]; window=available[-4:]
        continuous=len(window)==4 and [keys[m][0]for m in window]==list(range(index-3,index+1)) and all(keys[m][1]==fyr for m in window)
        for field in FLOWS.intersection(row):
            cells=[records[m][field]for m in window]; refs=tuple(ref for cell in cells for ref in cell['refs'])
            if not continuous:state='CACHE_STRICT_FOUR_QUARTER_WINDOW_ABSENT'
            elif any(c['state']not in('VALID','SOURCE_MISSING')for c in cells):state=next(c['state']for c in cells if c['state']not in('VALID','SOURCE_MISSING'))
            elif any(c['state']=='SOURCE_MISSING'for c in cells):state='HELD_SOURCE_Q4_YTD_FALLBACK_UNBOUND'if q==4 else'SOURCE_MISSING'
            else:state='VALID'
            value=sum((c['value']for c in cells),Fraction(0))if state=='VALID'else None
            result[month][field]={'value':value,'state':state,'refs':refs}
            audits.append({'report_month':month,'field':field,'fiscalperiod':labels[month],'inferred_fyr':fyr,'window_report_months':window,'continuous':continuous,'state':state,'exact_rational':str(value)if value is not None else None})
    return result,audits

class PurposeContext(BalanceContext):
    def __init__(self,records,target,dimension):super().__init__(records,target);self.dimension=dimension
    def read(self,field,lag=0,role='raw'):
        try:value=super().read(field,lag,role)
        except InputIssue as e:
            if field in {'ebit','ebitda','ebt','ncfcommon','ncfdebt','ncfdiv'}and e.code.startswith('SOURCE_MISSING_RAW_ROLE'):raise InputIssue('HELD_UNBOUND_NATIVE_DIRECT_HELPER_ALTERNATIVE_'+field)
            raise
        if field=='revenue'and value<0:raise InputIssue('HELD_NEGATIVE_SALE_UNBOUND_REVT_ALTERNATIVE')
        return value
    def gross_profit(self):
        if self.dimension=='ARY':
            try:return self.read('gp')
            except InputIssue as e:
                if not e.code.startswith('SOURCE_MISSING_RAW_ROLE'):raise
                self.branches.append('ANNUAL_SOURCE_NULL_GP_FALLBACK_REVENUE_MINUS_COR')
        else:self.branches.append('QUARTER_SOURCE_GP_CLEARED_USE_4Q_REVENUE_MINUS_COR')
        return self.read('revenue')-self.read('cor')
