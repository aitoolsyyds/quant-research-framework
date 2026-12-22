"""Two production slots with check-first priority and reserved comparison capacity."""
from functools import partial
import inspect
import sys

from upstream import GC_TASK, MOM_TASK, PRICE_TASK, FISCAL_TASK, ANCHOR, need

GIB=1<<30
COMPARE_RSS=2*GIB


def order(plan):
    prioritize={MOM_TASK,GC_TASK,PRICE_TASK,FISCAL_TASK}
    need(prioritize.issubset(plan) and ANCHOR in plan,"ADOPTED_PLAN_INSERTION_ANCHOR")
    result={}
    for key,node in plan.items():
        if key not in prioritize:
            result[key]=node
        if key==ANCHOR:
            for wanted in (MOM_TASK,GC_TASK,PRICE_TASK):
                result[wanted]=plan[wanted]
    result[FISCAL_TASK]=plan[FISCAL_TASK]
    need(len(result)==len(plan) and all(list(result).index(other)<list(result).index(key)
         for key,node in result.items() for other in node["task"]["dependencies"]),
         "DISPATCH_ORDER_MUST_PRESERVE_ALL_DEPENDENCIES")
    return result


def check_first(plan,rows):
    """Stable priority within stage. Dependencies and readiness remain the scheduler's own."""
    return sorted(plan.items(),key=lambda kv: rows[kv[0]]["phase"]!="check")


def admit(original,active,resource,policy,paths):
    if resource["lane"]=="production":
        memory=resource["rss_bytes"]+sum(w.resource["rss_bytes"] for w in active.values()
                                         if w.resource["lane"]=="production")
        if memory+COMPARE_RSS>policy["memory_budget_bytes"]:
            return "COMPARISON_MEMORY_RESERVED"
    return original(active,resource,policy,paths)


def enable(core,order_func=order,priority=check_first):
    """Alter only the iteration boundary of the previously pinned v2 scheduler."""
    loader=core.load_plan
    source=inspect.getsource(core.execute)
    old="            for task_id, node in plan.items():"
    new="            for task_id, node in _multifamily_check_first(plan, rows):"
    need(source.count(old)==1,"FROZEN_SCHEDULER_SINGLE_DISPATCH_LOOP")
    src=source.replace(old,new)
    core._multifamily_check_first=priority
    exec(compile(src,core.__file__+":MULTIFAMILY_PRIORITY","exec"),core.__dict__)
    core.admission=partial(admit,core.admission)
    def planned(*args,**kwargs):
        state,limits,plan,versions=loader(*args,**kwargs)
        need(limits["production_slots"]==2 and limits["comparison_slots"]==1 and
             limits["memory_budget_bytes"]==9*GIB and limits["min_free_disk_bytes"]==8*GIB
             and max(c["rss_bytes"] for c in limits["classes"].values()
                     if c["lane"]=="comparison")==COMPARE_RSS,"EXACT_FIXED_SHARED_RESOURCE_CAPACITY")
        return state,limits,order_func(plan),versions
    core.load_plan=planned
    return core


def launch(core,config,policy,action):
    save=sys.argv
    sys.argv=[core.__file__,"--config",str(config),"--policy",str(policy),action]
    try:
        return core.main()
    finally:
        sys.argv=save
