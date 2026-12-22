from pathlib import Path
import json,sys,copy,math
sys.dont_write_bytecode=True
from rank_core import calculate
from oracle import verify
h=Path(__file__).resolve().parent;cases=[]
def run(name,values):
 ids=['SHARADAR:'+str(i+1)for i in range(len(values))];rows=[{'security_id':sid,'open':o,'close':c,'input_ready':ok,'invalid_reason':None if ok else'FIXTURE_MISSING'}for sid,(o,c,ok)in zip(ids,values)];out=calculate(rows,ids);proof=verify(rows,out);assert not proof['issues'];assert out==calculate(list(reversed(rows)),ids)
 for chunk in [1,3,7]:
  transported=[]
  for start in range(0,len(rows),chunk):transported.extend(rows[start:start+chunk])
  assert out==calculate(transported,ids)
 cases.append({'name':name,'rows':len(rows),'proof':proof,'permutation_and3chunks_exact':True});return rows,out
rows,out=run('ties_and_invalid',[(1.,2.,True),(2.,4.,True),(3.,2.,True),(None,None,False)]);assert[out[0]['raw_rank'],out[1]['raw_rank'],out[2]['raw_rank']]==[.5,.5,1.]
rows,out=run('constant4',[(1.,1.,True)]*4);assert all(x['raw_rank']==.625 for x in out)
run('all_invalid4',[(None,None,False)]*4);run('one_valid',[(None,None,False),(1.,2.,True)]);run('domain_invalid',[(0.,1.,True),(1.,0.,True),(float('nan'),1.,True),(float('inf'),1.,True)]);run('numeric_precision_near_ratio',[(2.,math.nextafter(2.,0.),True),(3.,math.nextafter(3.,0.),True),(1.,1.,True)]);run('large_and_small',[(1e200,2e200,True),(1e-200,2e-200,True),(1e308,1e-308,True)])
ids=[x['security_id']for x in rows]
for name,bad in [('missing_key',rows[:-1]),('duplicate_key',rows+rows[:1]),('extra_key',rows+[dict(rows[0],security_id='SHARADAR:99')]),('future_label_column',[dict(x,future_label=1)for x in rows])]:
 try:calculate(bad,ids)
 except ValueError as e:cases.append({'name':name,'rejected':str(e)})
 else:raise AssertionError(name)
(h/'test_result.json').write_text(json.dumps({'status':'PASS_11_ARTIFICIAL_TEST_GROUPS_ONLY','cases':cases,'real_price_body_reads':0,'real033_values':0,'precision_profile_frozen_before_real':'exact ratio of observed binary64 prices; ties exact rational, no tolerance ties'},ensure_ascii=False,indent=2,allow_nan=False)+'\n');print('PASS',len(cases),'artificial groups, price reads0')
