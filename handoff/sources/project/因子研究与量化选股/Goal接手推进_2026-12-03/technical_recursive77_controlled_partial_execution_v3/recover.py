from pathlib import Path
import sys,os,json
H=Path(__file__).resolve().parent
sys.path.insert(0,str(H));import bridge as B
assert Path(B.__file__).resolve()==H/'bridge.py'
def main(scope):
 kind,task=sys.argv[1:];stage='storage'if kind=='storage'else'inspect94'if kind=='inspect'else Path(scope).name;cfg,p=B.config();assert task==p['task'] and Path(scope)==B.stage_scope(stage)
 functions=dict(partial69=B.compute69,inspect94=B.inspect94,remaining8=B.compute8,storage=B.storage);r=functions[stage]();name=dict(partial69='PARTIAL_RESULT.json',inspect94='INSPECTION.json',remaining8='NUMERICAL_RESULT.json',storage='STORAGE_RESULT.json')[stage];B.save(Path(scope)/name,r);print(json.dumps({k:r[k]for k in ['status','pid','keys']if k in r}))
if __name__=='__main__':raise SystemExit('USE_EXACT_GENERATED_SCOPE_STUB')
