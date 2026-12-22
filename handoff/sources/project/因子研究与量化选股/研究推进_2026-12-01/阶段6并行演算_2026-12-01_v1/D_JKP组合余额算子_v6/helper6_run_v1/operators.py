"""Six authorized helper operand deltas, strict NA paths retained."""
import importlib.util,sys
from pathlib import Path
P=Path(__file__).resolve().parent;PREV=P.parents[1]/'D_JKP共享余额算子_v5';sys.path.insert(0,str(PREV))
from operators_v5_1 import InputIssue,growth,change
spec=importlib.util.spec_from_file_location('accepted_v6_composite_for_six',P.parent/'operators.py');accepted=importlib.util.module_from_spec(spec);spec.loader.exec_module(accepted)

def calculate(name,context,count):
    base,suffix=name.split('_gr');horizon=36 if suffix.startswith('3')else 12
    if base not in('nca','ncl','oa'):raise ValueError('six-ID-only helper operator')
    if count<=horizon:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(horizon))
    def component(lag):
        if base=='nca':return context.read('assets',lag,role='at_x')-context.read('assetsc',lag,role='ca_x')
        if base=='ncl':return context.read('liabilities',lag)-context.read('liabilitiesc',lag,role='cl_x')
        # Preserve ca_x NA dependency in both helpers, never cancel symbolically.
        return accepted.component('coa',context,lag)+accepted.component('ncoa',context,lag)
    current=component(0);old=component(horizon)
    if suffix.endswith('a'):return change(current,old,context.read('assets',role='at_x'),horizon,count)
    return growth(current,old,horizon,count)
