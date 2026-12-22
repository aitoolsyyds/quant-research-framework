from pathlib import Path
from decimal import Decimal
import sys,json,hashlib,collections
P=Path.cwd();N=P/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';B=N/'B_阶段6统一调用_v19';sys.path.insert(0,str(B))
from typed_api import deserialize_features
from declared_numeric import encode_feature
out=N/'B_D24声明类型确定性再发布_v19';receipt=json.loads((out/'type_publication_receipt.json').read_text());oldpath=Path(receipt['input']['path']);raw=oldpath.read_bytes();assert len(raw)==5967003 and hashlib.sha256(raw).hexdigest()==receipt['input']['sha256'];old=json.loads(raw);newraw=(out/'feature_rows_declared_decimal.json').read_bytes();assert len(newraw)==5746894 and hashlib.sha256(newraw).hexdigest()=='91ecc5250fae7261f2b222a888c8b9f63f9b13e9aec83a4e60df5e67e9e0848e';new=json.loads(newraw);typed=deserialize_features(newraw.decode());assert len(old)==len(new)==len(typed)==5180;changed=collections.Counter();keys=set();finite=0
for prior,wire,obj in zip(old,new,typed):
 key=(wire['source_id'],wire['security_id'],wire['period_id'],wire['component_id']);assert key not in keys;keys.add(key)
 assert {k:v for k,v in prior.items()if k!='value_kind'}=={k:v for k,v in wire.items()if k!='value_kind'}
 assert wire['value_kind']==obj.value_kind=='decimal'and encode_feature(obj)['raw_value']==wire['raw_value']
 if wire['raw_value']is None:assert obj.raw_value is None
 else:assert type(obj.raw_value)is Decimal and obj.raw_value.as_tuple()==Decimal(prior['raw_value']).as_tuple();finite+=1
 if prior['value_kind']!=wire['value_kind']:changed['NULL'if prior['raw_value']is None else wire['source_id']]+=1
assert dict(changed)=={'NULL':3797,'OSAP:2026.10:RDAbility':108};assert finite==1383;files=list(out.iterdir());assert len(files)==3 and all(f.is_file()for f in files);size=sum(f.stat().st_size for f in files);assert size==5748163 and size<16777216
r=dict(status='PASS_ROOT_ALL5180_DECLARED_DECIMAL_API_ROUNDTRIP_TYPE_ONLY',keys=5180,finite_decimals=1383,NULL=3797,kind_changes=dict(changed),all_other_fields_equal=True,raw_decimal_text_preserved=True,output_files=3,whole_outputroot_bytes=size,source_cache_reads=0,new_math_runs=0,effects=0,scope='Two fixed D24 routes only; legacyB15runtime notmodified. Nativepoolscope clocks retained. Historicalovershoot remainsFAIL; newpublication usesfixedOutputRoot.')
Path(__file__).with_name('result.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps(r,ensure_ascii=False))
