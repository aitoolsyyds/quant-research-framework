from pathlib import Path
import json
FOLDERS={'C_Formulaic历史价格变化率八项_v6','C_Formulaic九项横截面组合_v4','C_横截面时序组合计算_v2','C_Formulaic五项时序计算_v3'}
def register(NUM,records,group,pin):
 release=json.loads((NUM.parent/'阶段5顺序数据验收/B_阶段5用途消费门槛_v1/release_bindings.json').read_text());candidate=json.loads(Path(release['inputs']['registry']['path']).read_text());candidate=candidate.get('records',candidate)if isinstance(candidate,dict)else candidate;byid={x['source_id']:x for x in candidate}
 for sid,rec in records.items():
  for route in rec['routes']:
   if route['kind']!='C81_metadata':continue
   v=route['C81_variant'];folder=Path(v['configuration']['path']).parent.name
   if folder not in FOLDERS:continue
   g=group(folder,'cross_formula',folder);c=json.loads(Path(g['contract']['path']).read_text());g['operator']=v['calculation_function']['module'];g['expected_output']=v['numeric_output_artifact'];g['C81_input']=pin(Path(__file__).resolve().parent/'C81_input/receipt.json')
   roles=byid[sid]['stage6_required_validation_conditions']['explicit_input_bindings'];roles=[dict(input=b['input'],actual_fields=c.get('return_role_selection',{}).get(b['input'],[f for f in b['actual_fields']if f!='stocks.closeadj']))for b in roles]
   assert all(x['actual_fields']for x in roles)
   route.update(group=g['group'],kind=g['kind'],role_bindings=roles)

def register_other(NUM,records,group,pin):
 release=json.loads((NUM.parent/'阶段5顺序数据验收/B_阶段5用途消费门槛_v1/release_bindings.json').read_text());candidate=json.loads(Path(release['inputs']['registry']['path']).read_text());candidate=candidate.get('records',candidate)if isinstance(candidate,dict)else candidate;byid={x['source_id']:x for x in candidate}
 for sid,rec in records.items():
  for rt in rec['routes']:
   if rt['kind']!='C81_metadata':continue
   v=rt['C81_variant'];cfg=Path(v['configuration']['path']);operator=Path(v['calculation_function']['module']['path']);parent=operator.parent.name
   if sid=='FORMULAIC101:018':
    g=group('C81_018_roots','cross018','C_Formulaic018_037计算_v5');g['checkpoint_interface']=pin(NUM/'B_Formulaic018_037审查_v1/checkpoint_interface.json')
   elif sid=='FORMULAIC101:033':
    g=group('C81_033_rank','cross033',cfg.parent.name);g['C81_input']=pin(Path(__file__).resolve().parent/'C81_input/receipt.json')
   elif parent=='C_共享时序算子扩展_v3':g=group('C81_close_series','close_series',parent,'run_contract.json')
   elif parent=='C_稳定RSQR项目实现_v4':g=group('C81_RSQR_stable','rsqr',parent)
   elif cfg.parent.name=='C_Qlib剩余字段族计算_v4':g=group('C81_QLIB26','qlib26',cfg.parent.name);g['native_operator']=pin(NUM/cfg.parent.name/'native_adapter.py');g['stable_operator']=pin(NUM/cfg.parent.name/'stable_wvma.py')
   elif parent=='C_Qlib_Formulaic计算实现_v2'and sid in ['QLIB::KMID','FORMULAIC101:012','FORMULAIC101:101']:g=group('C81_first3_REAL','quick3','C_共享时序算子扩展_v3/OHLCV_actual_v1')
   else:continue
   g['operator']=v['calculation_function']['module'];g.setdefault('expected_outputs',{})[sid]=v['numeric_output_artifact']
   rt.update(group=g['group'],kind=g['kind'],role_bindings=[dict(input=b['input'],actual_fields=[f for f in b['actual_fields']if f!='stocks.closeadj'])for b in byid[sid]['stage6_required_validation_conditions']['explicit_input_bindings']])
