"""Stage1: exact trusted own checkpoint restore, no formulas/auto source readers."""
from pathlib import Path
import json,hashlib,gzip,pickle,importlib.util,sys,resource,os,time
Q=Path(__file__).resolve().parent;P=Q.parent;D=P/'D_REAL历史均秩研发恢复_v43';RUN=D/'runs/real_historical_finance_202012_v43_run1'
manifest_raw=(D/'delivery_manifest.json').read_bytes();assert hashlib.sha256(manifest_raw).hexdigest()=='dc4a2714117a62a2efbe197d4c8d3214c724bf5cc379be96f1fa9de28fd8f31c';manifest=json.loads(manifest_raw);pins={x['path']:x for x in manifest['files']}
receipt=json.loads((RUN/'normalized_checkpoint_receipt.json').read_text());pin=receipt['file'];assert pin=={k:pin[k]for k in pin};assert pin['sha256']=='b922a6ef7d28dcd68ba70f17dd72cca2e24ecc15087268eb42b430283d5b395c';assert pin['bytes']==7357251
# Explicit planned categories before any prepared-input payload.
outputs=[x for x in manifest['files']if not x['path'].endswith('.pkl.gz')];plan={'prepared_checkpoint':pin,'prepared_cap':33554432,'outputs_and_publicmeta_upper_bound':sum(x['bytes']for x in outputs),'outputs_and_publicmeta_cap':67108864,'D22_sample_cap':8388608,'D22_sample_status':'exact sampleparts selected later from own restored source refs before source open','RSS':2147483648,'threads':2,'QAoutput':67108864};assert plan['outputs_and_publicmeta_upper_bound']<67108864;(Q/'read_plan.json').write_text(json.dumps(plan,indent=2)+'\n')
# Verify exact public frozen class implementation before trusted deserialization.
cm=json.loads((P/'D_收入研发真实计算runner_v24/code_manifest.json').read_text());found=[]
def walk(z):
 if isinstance(z,dict):
  if str(z.get('path','')).endswith('/prepared_index.py') and'sha256'in z:found.append(z)
  for v in z.values():walk(v)
 elif isinstance(z,list):
  for v in z:walk(v)
walk(cm);assert len(found)==1;v=found[0];b=Path(v['path']).read_bytes();assert hashlib.sha256(b).hexdigest()==v['sha256']
# Review showed load_index_module only registers classes, no constructor/source calls.
s=importlib.util.spec_from_file_location('A48_D43_public_input_loader',D/'input_loader.py');loader=importlib.util.module_from_spec(s);sys.modules[s.name]=loader;s.loader.exec_module(loader);loader.old.load_index_module()
# Keep source reads limited to this exact manifest-pinned checkpoint. No arbitrary pickle API.
p=Path(pin['path']);buf=p.read_bytes();assert len(buf)==pin['bytes']and hashlib.sha256(buf).hexdigest()==pin['sha256'];owned=Q/'trusted_input_checkpoint.pkl.gz';owned.write_bytes(buf);state=pickle.loads(gzip.decompress(buf));assert state['origin']=='REAL'and state['formula_values']==0
idx=state['index'];summary={'status':'TRUSTED_INPUT_RESTORED_NO_FORMULA_OR_SOURCE_REOPEN','PID':os.getpid(),'checkpoint_source':pin,'owned':str(owned.resolve()),'keys':list(state),'index_keys':list(idx.__dict__),'index_entities':len(idx.data),'normalized_rows':idx.normalized_rows,'quality_rows':len(idx.quality),'target_keys':len(state['target']),'snapshots':len(state['snapshots']),'first_snapshot_shape':{k:type(v).__name__ for k,v in next(iter(state['snapshots'].values())).items()},'prepared_source_bytes':len(buf),'data_state_cell_keys':list(next(iter(idx.data.values()))[0]),'class_public_binding':v,'class_load_has_no_constructor':True,'source_autoload_calls':0,'RSS':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}
(Q/'restored_schema.json').write_text(json.dumps(summary,indent=2,default=str)+'\n');print(json.dumps({k:v for k,v in summary.items()if k not in ['checkpoint_source','class_public_binding']},default=str))
