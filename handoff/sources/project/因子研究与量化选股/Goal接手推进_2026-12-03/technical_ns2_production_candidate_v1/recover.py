from pathlib import Path
import sys,json,os
import production as p
def main(own):
 kind,task=sys.argv[1:];s=p.doc(own/'SCOPE_READY.json');p.scope_path(s['bucket'],s['year'],s['mode'])
 for ref in p.doc(own/'PRODUCTION_RELEASE.json')['pins']:p.checked(ref)
 adapter=p.binding(own)
 native=int(task.split('_')[0]);p.need(str(native)in p.doc(own/'TARGETS.json')['targets'],'EXACT_NATIVE')
 if kind=='compute':
  result=adapter.compute(native);p.save(own/'segments'/(task+'.json'),dict(pid=os.getpid(),native=native,result=result,effects=False))
 elif kind=='check':print(json.dumps(adapter.check(native,allow_empty=True)))
 else:raise ValueError('ONLY_COMPUTE_CHECK')
