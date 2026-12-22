"""Metadata-only independent configuration readback, no body/RG read."""
import json,hashlib
from pathlib import Path
from generate_config import configuration
D=Path(__file__).resolve().parent
specs=configuration();saved=json.loads((D/'table_specs.json').read_text());assert specs==saved
fs=json.loads((D/'field_configs.json').read_text());footer=json.loads((D/'footer_binding.json').read_text());results=json.loads((D/'fixture_results.json').read_text())
assert len(fs)==33 and [len(specs[t]['fields']) for t in ('actions','events','insiders')]==[7,3,23]
assert len({(x['table'],x['name']) for x in fs})==33
for foot in footer:
 t=foot['table'];assert [f['name'] for f in specs[t]['fields']]==foot['fields']
 assert specs[t]['source_file_id']==foot['source_file_id_inherited']
 assert specs[t]['candidate_keys'] and all(k in foot['fields'] for k in specs[t]['candidate_keys'])
 assert not specs[t]['authorized'] and specs[t]['available_at'] is None and specs[t]['published_at'] is None and specs[t]['assumed_available_at'] is None
for path,b in json.loads((D/'input_bindings.json').read_text())['metadata_and_code'].items():
 p=Path(path);assert p.stat().st_size==b['bytes'] and hashlib.sha256(p.read_bytes()).hexdigest()==b['sha256']
assert results['status']=='PASS_ARTIFICIAL_FIXTURES_CONFIG_ONLY' and results['physical_fields_tested']==33
assert all('issuername'!=f['name'] for f in fs)
result={'status':'PASS_CONFIGURATION_READBACK_ONLY','configuration_callable_matches_A_dict_convention':True,'tables':3,'physical_fields':33,'source_body_RG_reads':0,'field_order_matches_footer':True,'all_metadata_bindings_match':True,'no_production_authorization':True}
(D/'delivery_readback.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result))
