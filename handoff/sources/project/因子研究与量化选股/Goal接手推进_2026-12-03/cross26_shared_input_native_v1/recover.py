from pathlib import Path
import json,sys
HERE=Path(__file__).resolve().parent;PIPE=HERE.parent.parent/'本地自动流水线_2026-12-03';sys.path.insert(0,str(PIPE/'other39_cross26'));from common import pin,doc
from prepare import prepare
assert sys.argv[1:]==['prepare','shared_market'];ref=pin(HERE.parent/'cross26_reference_seed_v1/SHARED_REQUEST.json');release=json.loads((HERE/'RELEASE.json').read_bytes());assert release['request']==ref
for r in release['code']:assert pin(Path(r['path']))==r
r=doc(ref);assert r['mode']=='prepared_real' and r['real_enabled'] and not r['efficacy_authorized'];out=HERE/'shared_market';print(json.dumps(prepare(r,out,ref,permit_real=True)))
