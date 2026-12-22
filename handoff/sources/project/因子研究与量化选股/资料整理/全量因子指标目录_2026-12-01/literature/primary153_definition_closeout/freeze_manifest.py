from closeout_common import *
from datetime import datetime,timezone
excluded={'manifest_v1.json','FREEZE_RECEIPT.json'}
files=[bind(p) for p in sorted(ROOT.iterdir()) if p.is_file() and p.name not in excluded]
manifest=dict(version='primary153-static-definition-closeout-v1',created_at=datetime.now(timezone.utc).isoformat(),source_pin=PIN,scope='Static source definition supplement only',artifacts=files,artifact_count=len(files),artifact_bytes=sum(f['bytes'] for f in files),readonly_source_bindings=json.loads((ROOT/'source_bindings.json').read_text()),entry='primary153_static_supplements.json',shared='shared_definition_contracts.json',patches=['priority_card_patch_proposals.json','additional_card_patch_proposals.json'],verification='static_metadata_verification.json',old_frozen_files_modified=False,factor_values_computed=0,market_data_downloads=0)
write('manifest_v1.json',manifest)
write('FREEZE_RECEIPT.json',dict(manifest=bind(ROOT/'manifest_v1.json'),artifact_count=len(files),artifact_bytes=manifest['artifact_bytes'],status='FIXED_LOCAL_DELIVERY_AWAITING_CONTROLLER_ACCEPTANCE'))
print(json.dumps(dict(manifest=bind(ROOT/'manifest_v1.json'),artifact_count=len(files),artifact_bytes=manifest['artifact_bytes']),ensure_ascii=False))
