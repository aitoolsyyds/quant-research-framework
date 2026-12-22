"""Copy byte-identical verified partial payloads; relocate only local reference metadata."""
from pathlib import Path
import json,hashlib,shutil
HERE=Path(__file__).resolve().parent
AUDIT=HERE.parent/'month61_legacy_transfer_v1/PARTIAL_READBACK.json'
def pin(path):
 raw=path.read_bytes();return dict(path=str(path),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def install(runner,out,plan,row):
 records=json.loads(AUDIT.read_bytes())['records'];scope=f"month61.{row['bucket']:02d}.{row['year']}";record,=(r for r in records if r['scope']==scope)
 refs={r['path']:r for r in record['members']};root=Path(record['legacy_root']);original=runner.CommitVerifier;called=False
 assert root.resolve()==root and out.resolve()==out and not root.is_relative_to(out) and not out.is_relative_to(root)
 def checked(path):
  assert str(path) in refs and pin(path)==refs[str(path)],'FROZEN_PARTIAL_DRIFT'
  return path.read_bytes()
 def copy_body(ref,target):
  source=Path(ref['path']);raw=checked(source)
  assert target.is_relative_to(out) and source.is_relative_to(root)
  target.parent.mkdir(parents=True,exist_ok=True)
  if target.exists():assert target.read_bytes()==raw,'DUPLICATE_LOCAL_SIDECAR_DRIFT'
  else:
   with target.open('xb') as f:f.write(raw)
  result=pin(target);assert (result['bytes'],result['sha256'])==(ref['bytes'],ref['sha256'])
  return result
 def factory(*args,**kwargs):
  nonlocal called
  assert not called,'REPEATED_TRANSFER';called=True
  verifier=original(*args,**kwargs)
  assert verifier.identity==record['legacy_identity'],'LEGACY_CALCULATION_IDENTITY_NOT_COMPATIBLE'
  nodes={f'{phase}_{n["sequence"]:02d}':(phase,n) for phase,group in plan['phase_keys'].items() for n in group['microbatches']}
  moved=[]
  for part in record['parts']:
   folder=root/'baseline'/part;phase,node=nodes[part]
   source=json.loads(checked(folder/'commit.json'))
   # Full original decoder and wire identity run on frozen source before relocation.
   assert verifier.verify(folder,phase,node)==source
   target=out/'baseline'/part;target.mkdir()
   new=json.loads(json.dumps(source))
   new['files']={kind:copy_body(ref,target/(kind+'.parquet')) for kind,ref in source['files'].items()}
   new['coordinate_pins']=[]
   for ref in source['coordinate_pins']:
    source_path=Path(ref['path']);new_ref=copy_body(ref,out/'native_coordinates'/source_path.name);new['coordinate_pins'].append(new_ref)
    assert json.loads(checked(source_path.with_suffix('.json')))==ref
    receipt=(out/'native_coordinates'/source_path.name).with_suffix('.json')
    if receipt.exists():assert json.loads(receipt.read_bytes())==new_ref
    else:receipt.write_text(json.dumps(new_ref,ensure_ascii=False,sort_keys=True)+'\n')
   (target/'commit.json').write_text(json.dumps(new,ensure_ascii=False,sort_keys=True)+'\n')
   # The unchanged verifier must accept every relocated wire before it may skip it.
   assert verifier.verify(target,phase,node)==new
   assert pin(folder/'commit.json')==refs[str(folder/'commit.json')], 'SOURCE_CHANGED_DURING_COPY'
   moved.append(dict(source=refs[str(folder/'commit.json')],relocated=pin(target/'commit.json'),keys=source['keys']))
  assert sum(x['keys'] for x in moved)==record['committed_keys']
  (out/'PARTIAL_TRANSFER.json').write_text(json.dumps(dict(scope=scope,legacy_identity=verifier.identity,retained_keys=record['committed_keys'],moved=moved,formula_changes=False,old_files_modified=False,original_wire_verifier_passed=True,effects=False),ensure_ascii=False,indent=2)+'\n')
  return verifier
 original_observe=runner.observe_io
 def observe(rx,root_arg,real,prepared_paths):
  assert root_arg==out and real is True
  # Existing explicit read-only registration; retain original audit and control cap.
  rx.register({Path(path):ref for path,ref in refs.items()},role='control')
  return original_observe(rx,root_arg,real,prepared_paths)
 runner.observe_io=observe
 runner.CommitVerifier=factory
