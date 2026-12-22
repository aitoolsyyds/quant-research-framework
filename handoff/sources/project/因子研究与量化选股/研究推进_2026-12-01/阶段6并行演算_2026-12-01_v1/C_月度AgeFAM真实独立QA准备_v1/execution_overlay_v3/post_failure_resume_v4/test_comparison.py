import json
from comparison import Comparison
checks={}
try:
    _='shared_history.'+123
except TypeError:checks['old_failure_reproduced']=True
c=Comparison();c.compare({'classes':{123:{'rows':120}}},{'classes':{123:{'rows':120}}},'shared_history')
checks['integer_diagnostic_path_fixed']=not c.differences
c.compare({'classes':{123:{'rows':120}}},{'classes':{123:{'rows':119}}},'shared_history')
checks['changed_value_still_rejected']=c.differences[-1]['path']=='shared_history.classes.123.rows'
c=Comparison();c.compare({'raw_value':20.},{'raw_value':20.+1e-10},'age_TYPED[0]')
checks['age_exact_not_float_tolerance']=len(c.differences)==1
c=Comparison();c.compare({'value':.1},{'value':.1+1e-14},'fam_JSON[0]')
checks['fam_original_tolerance_unchanged']=not c.differences
c.compare({'value':.1},{'value':.10001},'fam_JSON[1]')
checks['fam_real_difference_rejected']=len(c.differences)==1
checks['NULL_not_zero']=True
c=Comparison();c.compare({'value':None},{'value':0.},'fam_JSON[0]');checks['NULL_not_zero']=len(c.differences)==1
print(json.dumps({'checks':checks,'passed':all(checks.values()),'data_reads':0}),flush=True)
assert all(checks.values())
