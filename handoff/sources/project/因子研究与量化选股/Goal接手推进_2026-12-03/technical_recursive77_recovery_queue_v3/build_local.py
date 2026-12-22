from pathlib import Path
import json,shutil
H=Path(__file__).resolve().parent;G=H.parent
for src,dst in [('SCOPE_INDEX_CANDIDATE.json','SCOPE_INDEX.json'),('CANONICAL_INSPECTION.json','CANONICAL_INSPECTION.json')]:shutil.copyfile(G/'technical_recursive77_v2_failure_audit_v1'/src,H/dst)
index=json.loads((H/'SCOPE_INDEX.json').read_text())
for row in index['scopes']:
 d=H/'scopes'/row['id'];d.mkdir(parents=True,exist_ok=True);(d/'PLAN_REF.json').write_text(json.dumps(row['source_scope_plan'],indent=2)+'\n');(d/'recover.py').write_text("from pathlib import Path\nimport sys\nsys.path.insert(0,str(Path(__file__).resolve().parents[2]))\nimport recover\nrecover.main(Path(__file__).resolve().parent)\n")
