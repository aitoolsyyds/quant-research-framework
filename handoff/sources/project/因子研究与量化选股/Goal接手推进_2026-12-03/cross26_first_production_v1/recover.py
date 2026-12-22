from pathlib import Path
import sys,json
HERE=Path(__file__).resolve().parent;PIPE=HERE.parent.parent/'本地自动流水线_2026-12-03';sys.path.insert(0,str(PIPE/'other39_cross26'));import run as producer
import check as checker
from common import pin,doc
phase,task=sys.argv[1:];assert task=='cross26.44.2010';release=doc(pin(HERE/'RELEASE.json'))
for r in release['pins']:assert pin(Path(r['path']))==r
adopt=doc(pin(HERE/'ADOPTION.json'));ref=pin(HERE/'REQUEST.json');assert adopt['request']==ref and adopt['efficacy_authorized'] is False;r=doc(ref);assert r['endpoint_block']==8 and r['real_enabled'] and r['mode']=='prepared_real'
if phase=='compute':result=producer.compute(r,ref,HERE/'shared_market',HERE/'output')
elif phase=='check':
 e=doc(pin(HERE/'native'/task/'compute.exit.json'));ready=doc(pin(HERE/'output/RESULT_READY.json'));assert e['native_exit']==0 and e['reason'] is None and ready['native_pid']==e['pid'];result=checker.compare(ref,pin(HERE/'GOLD_READY.json'),HERE/'output',HERE/'CHECK_RECEIPT.json')
else:raise ValueError(phase)
print(json.dumps(result))
