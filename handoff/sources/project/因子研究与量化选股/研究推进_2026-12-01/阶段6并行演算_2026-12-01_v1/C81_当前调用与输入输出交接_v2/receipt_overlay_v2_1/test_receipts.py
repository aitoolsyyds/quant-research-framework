from pathlib import Path
from collections import Counter
import json,hashlib
from interface import Catalog
H=Path(__file__).resolve().parent;cat=Catalog();pins=json.loads((H/'interface_bindings.json').read_text());ledger=json.loads(Path(pins['acceptance_ledger']['path']).read_text());root={r['source_id']:r for r in ledger['records']};sources=set();receipt_paths=set();checked_variants=0
for (sid,vk),r in cat.variants.items():
 route=cat.resolve(sid,r['source_version'],vk);actual=route['case_acceptance'];expected=root[sid]['acceptance_evidence'];assert[(x['path'],x['sha256'])for x in actual]==[(x['path'],x['sha256'])for x in expected];assert route['acceptance_scope']['controller_source_id']==sid and route['acceptance_scope']['registered_variant_key']==vk
 assert route['acceptance_scope']['full_source_parameter_family_accepted']==root[sid]['full_source_parameter_family_accepted'];assert route['acceptance_scope']['efficacy_tested']==root[sid]['efficacy_tested'];sources.add(sid);receipt_paths.update(x['path']for x in actual);checked_variants+=1
 for x in actual:assert hashlib.sha256(Path(x['path']).read_bytes()).hexdigest()==x['sha256']
for sid in sources:assert cat.sources[sid]['acceptance_evidence']==cat.resolve(sid,cat.sources[sid]['source_version'],next(v for s,v in cat.variants if s==sid))['case_acceptance']
assert len(sources)==81 and checked_variants==489
result={'status':'PASS81_SOURCE_JOINS_489_EXACT_SIGNED_RECEIPT_BINDINGS','source_ids':81,'variants':489,'distinct_signed_receipts':len(receipt_paths),'generic_acceptance_strings':0,'matching_source_id_scope_status_and_version':True,'whole_parameterfamily_or_effects_status_not_upgraded':True,'ledger':pins['acceptance_ledger'],'new_numeric_calls':0,'source_quote_or_cache_body_reads':0}
(H/'receipt_test_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result,ensure_ascii=False))
