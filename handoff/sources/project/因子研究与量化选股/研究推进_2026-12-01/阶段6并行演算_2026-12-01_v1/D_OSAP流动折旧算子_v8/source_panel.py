"""Five-source annual month panel. Reuse accepted causal field-fill primitive."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent.parent/'D_共享财报公式组_v2'))
from context import Cell,causal_fill
from calculator import InputState as Issue

FILL={'depr':['depamor','ppnenet'],'pchdepr':['ppnenet'],'pchquick':['assetsc','inventory','liabilitiesc'],'currat':[],'pchcurrat':[]}
class Panel:
    def __init__(self,grid,target,name):
        self.grid={m:r for m,r in grid.items()if m<=target};self.target=target;self.anchor=target;self.name=name;self.used=[];self.branches=[];self.filled={}
        for field in FILL[name]:
            source={m:r[field]for m,r in self.grid.items()};filled=causal_fill(source);barrier=()
            for m in sorted(source):
                cell=source[m]
                if cell.status=='VALID':barrier=()
                elif cell.status!='SOURCE_MISSING':barrier=cell.refs
                elif barrier:
                    filled[m]=Cell(None,'REJECTED_FFILL_HISTORY_BARRIER',cell.refs+barrier)
            self.filled[field]=filled
    def child(self,target):
        out=object.__new__(Panel);out.grid=self.grid;out.target=target;out.anchor=self.anchor;out.name=self.name;out.used=[];out.branches=[];out.filled=self.filled;return out
    def read(self,field,lag=0):
        key=self.target-lag
        if key not in self.grid:
            self.branches.append('DECLARED_PROJECT_CALENDAR_GAP_AS_AUTHOR_NULL:'+str(key))
            return None
        cell=self.filled[field][key]if field in self.filled else self.grid[key][field]
        self.used.extend(dict(r,requested_field=field,requested_month=key,requested_calendar_lag=self.anchor-key)for r in cell.refs);self.branches.extend(cell.branches)
        if cell.status=='VALID':return cell.value
        if cell.status=='SOURCE_MISSING':return None
        raise Issue(cell.status+':'+field)
