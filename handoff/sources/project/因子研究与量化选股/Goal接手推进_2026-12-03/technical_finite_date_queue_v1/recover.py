from pathlib import Path
import json,os,sys
import parameter
ROOT=Path(sys.argv[3]).resolve();a=parameter.api_for(ROOT)
def main():
 kind,task=sys.argv[1:3];plan=a.doc(ROOT/'PLAN.json');assert task=='finite.queue.'+kind and kind in['prepare','aggregate']
 for r in plan['source_pins']+a.doc(ROOT/'CODE_RELEASE.json')['pins']:a.checked(r)
 if kind=='prepare':
  refs=[]
  for g in plan['groups']:
   p=ROOT/'scopes'/g['id'];result=a.bound(p)['prepare']();assert result['components']==g['components']and sorted(result['original_gold_keys'])==g['sample_keys'];refs.append(a.save(p/'PREPARED.json',result))
  result=dict(status='FINITE25_GROUP_DATE_PARAMETERS_PREPARED_NO_FACTOR',pid=os.getpid(),groups=refs,day=plan['day'],factor_calls=0)
 else:result=parameter.aggregate(ROOT)
 a.save(ROOT/('PREPARED.json'if kind=='prepare'else'AGGREGATED.json'),result)
if __name__=='__main__':main()
