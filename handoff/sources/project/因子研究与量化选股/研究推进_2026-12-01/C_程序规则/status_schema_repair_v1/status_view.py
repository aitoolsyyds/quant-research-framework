"""Read the explicit repaired/original path map as a typed union view. No output writes."""
from pathlib import Path
import csv,hashlib,json
from fixed_status_writer import CORE_COLUMNS,STATUS_COLUMNS,typed_frame

def read_status_view(period_id,manifest_path):
 manifest=json.loads(Path(manifest_path).read_text())
 if manifest['status']!='COMPLETE_STATUS_SCHEMA_REPAIR':raise ValueError('repair not complete')
 entry=manifest['months'][str(period_id)];path=Path(entry['path']);data=path.read_bytes()
 if len(data)!=entry['bytes'] or hashlib.sha256(data).hexdigest()!=entry['sha256']:raise ValueError('status view input changed')
 with path.open(newline='') as stream:
  reader=csv.reader(stream);columns=next(reader)
  if columns not in [CORE_COLUMNS,STATUS_COLUMNS]:raise ValueError('unknown view field order')
  records=[]
  for row in reader:
   if len(row)!=len(columns):raise ValueError('mixed-width input not allowed in repaired view')
   record=dict(zip(columns,row));record.setdefault('route',None);records.append(record)
 return typed_frame(records)
