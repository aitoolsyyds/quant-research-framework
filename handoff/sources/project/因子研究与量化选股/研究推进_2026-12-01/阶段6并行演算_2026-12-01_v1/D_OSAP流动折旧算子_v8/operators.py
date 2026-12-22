"""Five fixed code-version rules. Nonfinite outputs held; never generic NaN->0."""
from dataclasses import dataclass,field
from enum import Enum
from fractions import Fraction as F
from source_panel import Issue

class Nonfinite(Enum):
    NAN='NAN'
    INFINITY='INFINITY'

def divide(a,b):
    if a is None or b is None:return None
    if a==Nonfinite.NAN or b==Nonfinite.NAN:return Nonfinite.NAN
    if isinstance(a,Nonfinite)and isinstance(b,Nonfinite):return Nonfinite.NAN
    if isinstance(b,Nonfinite):return F(0)
    if isinstance(a,Nonfinite):return Nonfinite.INFINITY
    if b==0:return Nonfinite.NAN if a==0 else Nonfinite.INFINITY
    return a/b

def subtract(a,b):
    if a is None or b is None:return None
    if a==Nonfinite.NAN or b==Nonfinite.NAN:return Nonfinite.NAN
    if isinstance(a,Nonfinite)and isinstance(b,Nonfinite):return Nonfinite.NAN
    if isinstance(a,Nonfinite)or isinstance(b,Nonfinite):return Nonfinite.INFINITY
    return a-b

def current_ratio(ctx,lag=0):
    act=ctx.read('assetsc',lag)
    if act is None:
        leaves=[ctx.read(f,lag)for f in['cashneq','receivables','inventory']]
        act=None if any(x is None for x in leaves)else sum(leaves,F(0));ctx.branches.append('SOURCE_ACT2_FALLBACK_CASH_REC_INV')
    liability=ctx.read('liabilitiesc',lag)
    if liability is None:liability=ctx.read('payables',lag);ctx.branches.append('SOURCE_LCT_NULL_USE_AP')
    value=divide(act,liability)
    # Shared ZZ1 file fills NaN in both current and lag columns before exports.
    if value==Nonfinite.NAN:ctx.branches.append('SOURCE_PRE_CHANGE_FILL_NAN_TO_NULL');return None
    return value

@dataclass
class Signal:
    value:object=None
    used:list=field(default_factory=list)
    branches:list=field(default_factory=list)
    error:str|None=None

def quick_change(ctx):
    def quick(month):
        sub=ctx.child(month)
        try:
            den=sub.read('liabilitiesc')
            if den is None:den=F(0);sub.branches.append('SOURCE_FIELD_NULL_ZERO_liabilitiesc')
            if den==0:return Signal(None,sub.used,sub.branches+['SOURCE_QUICK_ZERO_DEN_NULL'])
            a,b=sub.read('assetsc'),sub.read('inventory')
            if a is None:a=F(0);sub.branches.append('SOURCE_FIELD_NULL_ZERO_assetsc')
            if b is None:b=F(0);sub.branches.append('SOURCE_FIELD_NULL_ZERO_inventory')
            return Signal((a-b)/den,sub.used,sub.branches)
        except Issue as exc:return Signal(None,sub.used,sub.branches,exc.code)
    def base(month):
        cur=quick(month)
        if cur.error or cur.value is None:return cur
        old=quick(month-12);used=cur.used+old.used;branches=cur.branches+old.branches
        if old.error:return Signal(None,used,branches,old.error)
        if old.value is None or old.value==0:return Signal(None,used,branches+['SOURCE_CHANGE_LAG_QUICK_NULL_OR_ZERO'])
        return Signal((cur.value-old.value)/old.value,used,branches)
    signals={m:base(m)for m in ctx.grid};pass_counts=[]
    for pass_number in range(10):
        updated={};count=0
        for month,current in signals.items():
            if current.error or current.value is not None:continue
            old=signals.get(month-12,Signal(None,[],['SOURCE_SIGNAL_CALENDAR_GAP_NULL']))
            used=current.used+old.used;branches=current.branches+old.branches
            if old.error:updated[month]=Signal(None,used,branches,'REJECTED_SIGNAL_HISTORY:'+old.error)
            elif old.value is None:updated[month]=Signal(F(0),used,branches+['SOURCE_BOTH_SIGNAL_NULL_ZERO_PASS_'+str(pass_number+1)]);count+=1
            else:updated[month]=Signal(None,used,branches+['SOURCE_PRIOR_SIGNAL_NON_NULL_KEEP_NULL'])
        signals.update(updated);pass_counts.append(count)
        if count==0:break
    result=signals[ctx.target];ctx.used.extend(result.used);ctx.branches.extend(result.branches);ctx.branches.append('SOURCE_PCHQUICK_SIMULTANEOUS_PASSES:'+str(pass_counts))
    if result.error:raise Issue(result.error)
    return result.value

def calculate(name,ctx):
    if ctx.target not in ctx.grid:raise Issue('MISSING_CURRENT_AUTHOR_MODEL_MONTH')
    if name=='depr':
        ppent=ctx.read('ppnenet')
        if ppent==0:raise Issue('SOURCE_EXPLICIT_PPENT_ZERO_NULL')
        dp=ctx.read('depamor')
        if ppent is None:
            if dp is None:raise Issue('SOURCE_DEFINED_NULL_DP_UNAVAILABLE')
            if dp==0:ctx.branches.append('SOURCE_LITERAL_UNIT_INVARIANT_ZERO');return F(0)
            raise Issue('HELD_UNBOUND_PPENT_0_001_AMOUNT_UNIT')
        value=divide(dp,ppent)
    elif name=='pchdepr':
        a=divide(ctx.read('depamor'),ctx.read('ppnenet'));b=divide(ctx.read('depamor',12),ctx.read('ppnenet',12));value=divide(subtract(a,b),b)
    elif name=='currat':value=current_ratio(ctx)
    elif name=='pchcurrat':
        a=current_ratio(ctx);b=current_ratio(ctx,12);value=divide(subtract(a,b),b)
        if value is None:ctx.branches.append('SOURCE_COMPUTED_NULL_TO_ZERO_ONLY');return F(0)
    elif name=='pchquick':value=quick_change(ctx)
    else:raise ValueError('only five fixed source IDs')
    if value is None:raise Issue('SOURCE_DEFINED_NULL')
    if isinstance(value,Nonfinite):raise Issue('HELD_SOURCE_NONFINITE_'+value.value)
    return value
