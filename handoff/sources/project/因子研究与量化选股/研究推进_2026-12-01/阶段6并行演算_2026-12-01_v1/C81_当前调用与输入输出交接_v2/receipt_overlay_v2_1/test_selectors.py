from pathlib import Path
from collections import Counter
import json,ast,re,hashlib,sys
import pyarrow.parquet as pq
from interface import Catalog
H=Path(__file__).resolve().parent;cat=Catalog();records=list(cat.variants.values());numeric_cache={};json_cache={};case_rows=0;issues=[];symbols={}
variant_counts=Counter(r['source_id']for r in records)
for r in records:
 selected=cat.resolve(r['source_id'],r['source_version'],r['variant_key']);assert selected['implementation_version']==r['implementation_version']
 p=Path(r['calculation_function']['module']['path'])
 if str(p)not in symbols:
  tree=ast.parse(p.read_text());names={x.name for x in tree.body if isinstance(x,ast.FunctionDef)}
  for x in tree.body:
   if isinstance(x,ast.ClassDef):names.update(x.name+'.'+y.name for y in x.body if isinstance(y,ast.FunctionDef))
  symbols[str(p)]=names
 assert all(x.strip()in symbols[str(p)]for x in re.split(r'[/+]',r['calculation_function']['callable']))
 op=Path(r['numeric_output_artifact']['path']);key=str(op)
 if key not in numeric_cache:
  if op.suffix=='.parquet':
   footer=pq.ParquetFile(op);names=footer.schema_arrow.names;cols=[x for x in ['source_id','variant_key','project_version']if x in names];rows=footer.read(columns=cols).to_pylist();numeric_cache[key]=(rows,set(names))
  else:
   j=json.loads(op.read_text());rows=j['outputs'];assert isinstance(rows,list);names=set().union(*(x.keys()for x in rows));numeric_cache[key]=(rows,names)
 rows,names=numeric_cache[key];selected_rows=[x for x in rows if x.get('source_id')==r['source_id']]
 if 'variant_key'in names:selected_rows=[x for x in selected_rows if x['variant_key']==r['variant_key']]
 else:assert variant_counts[r['source_id']]==1,'MULTIVARIANT_ARTIFACT_MISSING_KEY'
 assert selected_rows,(r['source_id'],r['variant_key'],op)
 assert r['artifact_selector']['primary_value_field']in names,(r['source_id'],'primaryfield')
 assert all(x['project_version']==r['implementation_version']for x in selected_rows),(r['source_id'],r['implementation_version'],{x['project_version']for x in selected_rows})
 case_rows+=len(selected_rows)
 # Explicit current implementation resolves; no implicit source-native repair substitution.
 assert cat.resolve(r['source_id'],r['source_version'],r['variant_key'],implementation_version=r['implementation_version'])['variant_key']==r['variant_key']
rejections=[]
ref=next(r for r in records if r['source_id']=='FORMULAIC101:037')
for label,source,version,var,impl in [
 ('unknownID',ref['source_id']+'X',ref['source_version'],'exact_AST',None),
 ('wrongVersion',ref['source_id'],'unbound','exact_AST',None),
 ('wrongVariant',ref['source_id'],ref['source_version'],'default',None),
 ('old037',ref['source_id'],ref['source_version'],'exact_AST','PROJECT_FORMULAIC037_EXACT_CORR_ORDER_FULL201_V1'),
 ('nativeWVMA','QLIB::WVMA',cat.sources['QLIB::WVMA']['source_version'],next(r['variant_key']for r in records if r['source_id']=='QLIB::WVMA'),'QLIB_NATIVE_DEFAULT_2020_DECLARED_INPUT_PREFIX_v1'),
 ('nativeRSQR','QLIB::RSQR',cat.sources['QLIB::RSQR']['source_version'],next(r['variant_key']for r in records if r['source_id']=='QLIB::RSQR'),'QLIB_native_close_v3')]:
 try:cat.resolve(source,version,var,implementation_version=impl)
 except ValueError as e:rejections.append({'label':label,'error':str(e)})
 else:raise AssertionError(label)
assert all(cat.sources[s]['status']=='CONTROLLER_ACCEPTED_SCOPED_CASE'for s in cat.sources)
assert len(records)==489 and len(cat.sources)==81
result={'status':'PASS489_EFFECTIVE_METADATA_CALLS_AND_ARTIFACT_SELECTORS','default_resolver_calls':489,'explicit_current_implementation_calls':489,'unique_source_ids':81,'unique_variant_keys_with_source':489,'matched_existing_artifact_records':case_rows,'distinct_numeric_artifacts':len(numeric_cache),'primary_value_fields_and_actual_case_versions_checked':True,'actual_module_callable_symbols_checked':True,'rejections':rejections,'old037_as_default':False,'new_math_calls':0,'source_quote_or_cache_body_reads':0,'existing_accepted_output_metadata_projection_only':True,'no_unified_calculation_engine_claim':True}
(H/'selector_test_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result,ensure_ascii=False))
