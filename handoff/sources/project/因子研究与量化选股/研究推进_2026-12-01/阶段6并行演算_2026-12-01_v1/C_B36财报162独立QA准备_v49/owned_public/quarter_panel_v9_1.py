"""Small quarterly and annual month adapters, explicit native filing proxy clock."""
import sys
from pathlib import Path
from fractions import Fraction as F
from datetime import date
sys.path.insert(0,str(Path(__file__).resolve().parent.parent/'D_共享财报公式组_v2'))
from calculator import InputState as Issue
from context import Cell,causal_fill

def month(day):d=date.fromisoformat(str(day));return d.year*12+d.month-1

def quarter_start(reportperiod,filing_date):
    report=month(reportperiod);filed=month(filing_date)
    if filed-report>6:return None  # Declared project proxy, not a known rdq observation.
    return max(report+3,filed)

class QuarterPanel:
    def __init__(self,qgrid,ygrid,target,name):
        self.qgrid={k:v for k,v in qgrid.items()if k<=target};self.ygrid={k:v for k,v in ygrid.items()if k<=target};self.target=target;self.used=[];self.branches=[];self.filled={}
        fields=['revenue','cor','assets']if name=='GPlag_q'else['rnd','revenue']if name=='rd_sale_q'else[]
        for f in fields:
            original={m:r[f]for m,r in self.qgrid.items()};filled=causal_fill(original);barrier=()
            for m in sorted(original):
                c=original[m]
                if c.status=='VALID':barrier=()
                elif c.status!='SOURCE_MISSING':barrier=c.refs
                elif barrier:filled[m]=Cell(None,'REJECTED_FFILL_HISTORY_BARRIER',c.refs+barrier)
            self.filled[f]=filled
    @staticmethod
    def sum(values):return None if any(v is None for v in values)else sum(values,F(0))
    @staticmethod
    def negative(value):return None if value is None else-value
    @staticmethod
    def difference(a,b):return None if a is None or b is None else a-b
    def read(self,field,lag=0,dimension='ARQ',null_zero=False):
        key=self.target-lag;grid=self.qgrid if dimension=='ARQ'else self.ygrid
        if key not in grid:self.branches.append('DECLARED_'+dimension+'_CALENDAR_MODEL_GAP_NULL:'+str(lag));return F(0)if null_zero else None
        cell=self.filled[field][key]if dimension=='ARQ'and field in self.filled else grid[key][field]
        self.used.extend(dict(r,requested_field=field,requested_dimension=dimension,requested_calendar_lag=lag)for r in cell.refs);self.branches.extend(cell.branches)
        if cell.status=='VALID':return cell.value
        if cell.status=='SOURCE_MISSING':
            if null_zero:self.branches.append('SOURCE_EXPLICIT_NULL_ZERO_'+field);return F(0)
            return None
        raise Issue(cell.status+':'+dimension+':'+field)

    def require_row(self,dimension):
        grid=self.qgrid if dimension=='ARQ'else self.ygrid
        if self.target not in grid:raise Issue('MISSING_CURRENT_'+dimension+'_MODEL_ROW')
        evidence=next((cell.refs for cell in grid[self.target].values()if cell.refs),())
        if not evidence:raise Issue('MISSING_CURRENT_'+dimension+'_ROW_MEMBERSHIP_TIME')
        self.used.extend(dict(r,requested_field='ROW_MEMBERSHIP_ONLY',requested_dimension=dimension,requested_calendar_lag=0)for r in evidence)
        self.branches.append('CURRENT_'+dimension+'_ROW_MEMBERSHIP_REQUIRED')
