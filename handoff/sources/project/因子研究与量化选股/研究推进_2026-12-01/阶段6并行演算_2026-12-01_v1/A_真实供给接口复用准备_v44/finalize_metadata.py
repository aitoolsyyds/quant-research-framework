"""Bind controller input receipts and exact field contracts after metadata mapping build."""
from pathlib import Path
import json,hashlib
Q=Path(__file__).resolve().parent;P=Q.parent;R=P.parents[1];M=R/'中控/新中控接手_2026-12-01'
def read(p):return json.loads(Path(p).read_text())
def binding(p):
 z=Path(p).read_bytes();return dict(path=str(Path(p)),bytes=len(z),sha256=hashlib.sha256(z).hexdigest())
families=read(Q/'data_family_inventory.json');inp=read(Q/'input_manifest.json');by={x['path']:x for x in inp['files']}
links={'PRICE_FIXED3':'共享OHLCV真实输入中控验收_v1.json','MONTH_CALENDAR':'ALXN5789行长季节性输入中控验收_v1.json','CS_DAILY2020':'2020全命名空间共享行情缓存中控验收_v1.json','CS_MONTHLY_FULLPOOL':'市场历史V16共享输入有界中控验收_v1.json','HISTORICAL_FINANCE2':'收入研发V22修正共享输入数据语义中控验收_v1.json','PUBLIC_FF_RF5':'公共FF3日期mask限定回顾用途中控验收_v1.json','NATIVE_AGE_FAM_BETA3':'市场历史V16共享输入有界中控验收_v1.json','FISCAL162':'阶段5总体中控验收_v1.json'}
for fam,n in links.items():
 p=M/n;ref=binding(p);d=read(p);families[fam]['controller_evidence']=dict(binding=ref,receipt_status=d.get('status'),applies_to='Existing input acceptance only, not proposed REAL compute bridge');by[str(p)]=ref
fields_path=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1/fields_303.json';fields=read(fields_path)
families['FISCAL162']['exact_field_contracts']=[r for r in fields if r['table']=='fundamentals'and r['source_field']in families['FISCAL162']['required_fields']]
families['HISTORICAL_FINANCE2']['exact_field_contracts']=[r for r in fields if r['table']=='fundamentals'and r['source_field']in ['revenue','revenueusd','rnd']]
families['PRICE_FIXED3']['exact_field_contracts']=[r for r in fields if r['table']=='stocks'and r['source_field']in ['open','high','low','close','closeadj','closeunadj','volume','date']]
rows=read(Q/'source_mapping533.json')['rows'];assert all(r.get('source_version')is not None and r.get('selected_project_version')is not None for r in rows if r['partition']!='SKIP6');assert len(families['FISCAL162']['exact_field_contracts'])==len(families['FISCAL162']['required_fields'])
(Q/'data_family_inventory.json').write_text(json.dumps(families,ensure_ascii=False,indent=2)+'\n');inp['files']=list(by.values());(Q/'input_manifest.json').write_text(json.dumps(inp,ensure_ascii=False,indent=2)+'\n')
print('PASS metadata source527 version completeness; exact financial fields',len(families['FISCAL162']['exact_field_contracts']))
