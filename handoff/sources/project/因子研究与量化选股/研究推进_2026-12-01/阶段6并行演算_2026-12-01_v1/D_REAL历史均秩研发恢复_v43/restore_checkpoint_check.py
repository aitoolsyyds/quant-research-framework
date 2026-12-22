"""One bounded read of our own trusted input checkpoint; no source reopening, no factor evaluation."""
from pathlib import Path
import sys,json,gzip,pickle,hashlib,resource,time
sys.dont_write_bytecode=True
from input_loader import old
H=Path(__file__).resolve().parent;R=H/'runs/real_historical_finance_202012_v43_run1'
receipt=json.loads((R/'normalized_checkpoint_receipt.json').read_text());pin=receipt['file'];p=Path(pin['path']);buf=p.read_bytes()
assert len(buf)==pin['bytes'] and hashlib.sha256(buf).hexdigest()==pin['sha256']
old.load_index_module() # Register the exact accepted PreparedIndex class; no payload read in this import.
t=time.monotonic();s=pickle.loads(gzip.decompress(buf));idx=s['index']
assert s['origin']=='REAL' and s['formula_values']==0 and len(s['target'])==2590
assert len(idx.data)==receipt['expected_entities'] and idx.normalized_rows==receipt['normalized_rows']
notes=idx.notices
scope={c:notes[c].value_counts(dropna=False).to_dict() for c in ['notice_type','affected_periods','affected_concepts','use_rule']}
assert set(scope)=={'notice_type','affected_periods','affected_concepts','use_rule'}
r=dict(status='OWN_TRUSTED_INPUT_CHECKPOINT_RESTORED_NO_FORMULA_REPLAY',payload_reads=[dict(path=str(p),bytes=len(buf),sha256=pin['sha256'],opens=1)],entities=len(idx.data),normalized_rows=idx.normalized_rows,quality_rows=len(idx.quality),snapshots=len(s['snapshots']),target_keys=len(s['target']),formula_values_computed=0,original_source_reads=0,scope_frequency=scope,scope_decision='No per-field clearance adopted; original scope review states retained. CSV text is not upgraded to validated field-specific certification.',seconds=time.monotonic()-t,RSS=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
(H/'checkpoint_restore_and_scope.json').write_text(json.dumps(r,ensure_ascii=False,indent=2,default=str)+'\n')
print(json.dumps({k:v for k,v in r.items() if k not in ['scope_frequency','payload_reads']},ensure_ascii=False))
