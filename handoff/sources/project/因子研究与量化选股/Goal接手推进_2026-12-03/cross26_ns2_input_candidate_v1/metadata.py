"""Pure metadata factory bridge; no Parquet payload or factor work."""
import ast,json,sys
from pathlib import Path
import adapter as a
H=a.H;G=a.G;P=a.P

def materialize(year,bucket):
 assert year in ['2024','2025']and type(bucket)is int and 0<=bucket<64
 sys.path.insert(0,str(P));factory=a.load(P/'scope_factory.py','_original_year_scope_metadata_factory');node=next(n for n in ast.parse((P/'scope_factory.py').read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='materialize_scope');code=ast.get_source_segment((P/'scope_factory.py').read_text(),node);old="range(2011,2024)";assert code.count(old)==1;code=code.replace(old,'range(2024,2026)');old="GOAL/'other6_bucket08_input_audit_v1/CACHE64_WITH_VERIFIED_BUCKET08.json'";assert code.count(old)==1;code=code.replace(old,'CATALOG');code=code.replace("namespace2_required=False","namespace2_required=True").replace("status='2011_FULL21052_REFERENCE_METADATA_BOUND_NOT_INPUT_QA'","status='FULL21052_NS2_YEAR_METADATA_BOUND_NOT_INPUT_QA'")
 ns=vars(factory).copy();ns.update(HERE=H/'scopes',CATALOG=H/'CATALOG.json');exec(compile(code,str(P/'scope_factory.py')+':ns2_metadata_binding_only','exec'),ns);own=H/'scopes'/year/f'bucket_{bucket:02d}';ns['materialize_scope'](year,bucket,own)
 r=json.loads((own/'REQUEST.json').read_bytes());r['ns2_source_binding']=a.pin(H/'SOURCE_BINDING.json');(own/'REQUEST.json').write_text(json.dumps(r,indent=2)+'\n');b=json.loads((own/'INPUT_BINDING.json').read_bytes());b['request']=a.pin(own/'REQUEST.json');b['ns2_source_binding']=a.pin(H/'SOURCE_BINDING.json');b['terminal_calendar_role']='CALENDAR_ONLY_255_MINUS2_NO_QUOTE_READ'if year=='2025'else'ORIGINAL_CALENDAR_ALL_OBSERVATION_DOMAIN';(own/'INPUT_BINDING.json').write_text(json.dumps(b,indent=2)+'\n')
 builder=own/'build_expected.py';builder.write_text(a.oracle_source(builder.read_text(),year))
 pins=[a.pin(p)for p in sorted(own.rglob('*'))if p.is_file()and p.name!='SCOPE_RELEASE.json'];(own/'SCOPE_RELEASE.json').write_text(json.dumps(dict(status='FROZEN_NS2_METADATA_NOT_REAL_INPUT',pins=pins),indent=2)+'\n');return own
