from pathlib import Path
import json
MAP={
 'JKP价格高点单项真实计算中控验收_v1.json':('A_JKP价格高点单项适配_v13','prc_high','contract.json','raw_results.json','signed_gate.py'),
 'JKP日度最大收益波动与流动性四项中控验收_v1.json':('A_JKP日度五项复用核验_v12','jkp_ff','contract.json','../A_市场66与月窗组件_v8/JKP_daily_FF3_mask_components_v1/raw_results.json','../A_市场66与月窗组件_v8/JKP_daily_FF3_mask_components_v1/daily_stats.py'),
 'MOM_ROC首批真实数值中控验收_v1.json':('A_下一批价格计算_v1','momroc','contract.json','raw_results.json','price_kernel.py'),
 'High52三证券限定计算中控验收_v1.json':('A_市场66与月窗组件_v8','high52','High52_contract.json','High52_raw_results.json','high52.py'),
 '日最大收益与总体偏度两项项目计算中控验收_v1.json':('A_市场66与月窗组件_v8/OSAP_daily_max_skew_components_v1','moments','contract.json','raw_results.json','moments.py'),
 'JKP价格水平字段适配3真实案例中控验收_v1.json':('A_剩余18与非close接口_v6','prc','prc_effective_delta.json','execution_retry_v2/raw_results.json','prc_adapter.py'),
 '并行首批RSI真实数值中控验收_v1.json':('C_RSI真实演算_v3','rsi_real','policy.json','runs/rsi_three_native_202012_fixedseed_v3/raw_outputs.json','real_entry.py'),
 'MomRev完整2590池真实计算中控验收_v1.json':('A_完整总体与市场余项_v9/MomRev_full_decision_population_v1','momrev','contract.json','raw_results.json','../source_qcut.py'),
 'MomVol完整2590参考池真实计算中控验收_v1.json':('A_完整总体与市场余项_v9/MomVol_full_decision_population_v1','momvol','contract.json','raw_results.json','../source_qcut.py'),
}
def register(NUM,records,group,pin,digest):
 rel=json.loads((NUM.parent/'阶段5顺序数据验收/B_阶段5用途消费门槛_v1/release_bindings.json').read_text());rows=json.loads(Path(rel['inputs']['registry']['path']).read_text());rows=rows.get('records',rows)if isinstance(rows,dict)else rows;bindings={x['source_id']:x['stage6_required_validation_conditions']['explicit_input_bindings']for x in rows}
 for sid,rec in records.items():
  names={Path(x['path']).name for x in rec['root_receipts']};matches=[MAP[x]for x in names if x in MAP]
  if not matches:continue
  folder,style,contract,expected,operator=matches[0];g=group(style,'tail_market',folder,contract);c=json.loads(Path(g['contract']['path']).read_text());g.update(tail_style=style,expected_output=pin(NUM/folder/expected),operator=pin(NUM/folder/operator))
  if style=='momvol':g['monthly_inputs']=pin(NUM/folder/'monthly_volume_inputs_REAL.parquet')
  roles=bindings[sid];params={};version=c.get('execution_version',c.get('project_version',c.get('version','REGISTERED_FIXEDCASE_'+style)))
  if style=='prc_high':version=c['request']['project_version'];params={'min_ret_exc':c['min_ret_exc'],'min_price':c['min_price']};roles=[dict(input=c['request']['role'],actual_fields=[c['request']['field']])]
  if style=='jkp_ff':version=c['old_contract']['version'];roles=[dict(input=role,actual_fields=fields)for source_id,role,fields in c['stage5_uses']if source_id==sid]
  if style=='momroc':params={'timeperiod':10}
  if style=='rsi_real':params=c['parameters'];g['launch_metadata']=pin(NUM/folder/'launch_plan.json');g['result_contract']=pin(NUM/folder/'result_contract.json')
  if style=='prc':version=c['version'];roles=[dict(input=c['role'],actual_fields=[c['field']])]
  if style=='high52':roles=[dict(input=c['source_role'],actual_fields=[c['registered_binding']['field']],binding=c['registered_binding'])]
  if style in ['momrev','momvol']:roles=[dict(input=b['input'],actual_fields=[f for f in b['actual_fields']if f not in ['stocks.close']])for b in roles]
  basis=style+':'+g['contract']['sha256'];rid=digest(dict(source=sid,version=version,basis=basis,params=params));rec['routes'].append(dict(signed_contract=g['contract']if style=='prc_high'else None,guard_kind='SIGNED_PRCHIGH_DELTA'if style=='prc_high'else'SIGNED_PRC_DELTA'if style=='prc'else'STAGE5_NATIVE',route_id=rid,project_version=version,input_basis=basis,parameters=params,group=g['group'],kind=g['kind'],execution_state='ADAPTER_PENDING',role_bindings=roles,root_receipts=rec['root_receipts']))
