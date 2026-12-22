from common_final import *
from datetime import datetime,timezone
import pyarrow.parquet as pq

def main():
 oldcat=read_json(V3/'production/catalog.json');g6=read_json(G6/'active_quality_registry.json');g1conf=read_json(G1/'production/config.json');basefields=read_json(STAGE/'B_全局清洗底座/field_coverage_303.json');tables={};fields=[]
 receipts={'descriptions':'G0_G1四表清洗中控验收_v1.json','tickers':'G0_G1四表清洗中控验收_v1.json','metrics':'G0_G1四表清洗中控验收_v1.json','sp500':'G0_G1四表清洗中控验收_v1.json','stocks':'G2_行情领域适配组件中控验收_v1.json','fundamentals':'G5_全财报清洗中控验收_v1.json','actions':'G3_生产首批中控验收_v1.json','events':'G3_生产首批中控验收_v1.json','insiders':'G3_生产第二批中控验收_v1.json','daily':'G4_daily全表清洗中控验收_v1.json','funds':'G4_生产第二批中控验收_v1.json','holdings':'G6_holdings全表清洗中控验收_v1.json','holdings_ticker':'G6_零安全生产首批中控验收_v1.json','holdings_investor':'G6_零安全生产首批中控验收_v1.json'}
 for t in oldcat['tables']:
  qdir={};route='foundation';quality_version='signed-native-normalized';binds=[]
  if t in g1conf and t in ['descriptions','tickers','metrics','sp500']:
   spec=g1conf[t];root=G1/'production';sp=None;stp=root/read_json(root/'catalog.json')['tables'][t]['state_path'];state=read_json(stp);state['committed_rows']=sum(p['rows'] for p in state['committed_parts']);part=state['committed_parts'][0];schema=pq.read_schema(root/part['facts']['path']);binds=[binding(stp),binding(root/'config.json'),binding(root/'catalog.json')];quality_version='frozen-G1-full';qdir={'schema':'G1-sparse-field-issues+rowmask+globalkeys','field_QC_parts':[binding(root/p['qc']['path']) for p in state['committed_parts']],'issue_parts':[{'path':str(root/p['issues']['path']),'sha256':p['issues']['sha256']} for p in state['committed_parts']],'global_key_flags':{'path':str(root/state['global_key_flags']['path']),**{k:v for k,v in state['global_key_flags'].items() if k!='path'}}}
  elif t=='stocks':
   c=read_json(V2/'production/catalog.json')['tables'][t];descriptor=read_json(c['descriptor_path']);spec=g1conf[t];state={'status':'COMPLETE','committed_rows':descriptor['facts_rows']};first=Path(descriptor['parts'][0]['path']);schema=pq.read_schema(first);binds=[binding(c['descriptor_path']),binding(c['adapter_path'])];quality_version='accepted-G2-domain-adapter';qdir={'schema':'signedG2 field_issue_mask/nativecandidate/actualNULL andexplicitassumedmodel','descriptor':c['descriptor_path'],'no_new_price_rows_copied':True}
  else:
   root=V2/'production' if t=='fundamentals' else V3/'production/tables'/t;spec=read_json(root/'spec.json');state=read_json(root/'state.json');schema=pq.read_schema(root/state['committed_parts'][0]['facts']['path']);binds=[binding(root/'spec.json'),binding(root/'state.json'),binding(root/'catalog.json')];qdir={'schema':'vector-parse/domain/context+errors+rowmask/globalkeys','field_QC_parts':[{'path':str(root/p['qc']['path']),**{k:v for k,v in p['qc'].items() if k!='path'}} for p in state['committed_parts']],'global_key_QC':{'path':str(root/state['global_key_qc']['path']),**{k:v for k,v in state['global_key_qc'].items() if k!='path'}}}
   if t in g6['tables']:
    route='active_G6_quality';quality_version='G6-ALL-TABLES-COMPLETE-ZERO-SAFE-20261201';qdir={'schema':'GenerationReader effective correctedprefix+zero-safe-newparts','generation':str(G6/'active_quality_registry.json'),'parts':g6['tables'][t]['parts'],'raw_original_QC_not_current':True}
  assert state['status']=='COMPLETE' and state['committed_rows']==spec['source_rows']
  checked(binding(M/receipts[t]));tables[t]={'route':route,'status':'COMPLETE','rows':state['committed_rows'],'source_fields':len(spec['fields']),'family':oldcat['tables'][t]['family'],'metadata_bindings':binds,'controller_receipt':binding(M/receipts[t]),'quality_version':quality_version,'quality_directory':qdir,'actual_published_available':'NULL_UNKNOWN;date-only not timestamp','not_factor_or_historical_use_acceptance':True}
  sourceconf={x['name']:x for x in spec['fields']}
  for f in [x for x in basefields if x['table']==t]:
   n=f['source_field'];x=dict(sourceconf[n]);
   if t=='stocks':
    units={'open':'USD/fixed_snapshot_split_adjusted_share','high':'USD/fixed_snapshot_split_adjusted_share','low':'USD/fixed_snapshot_split_adjusted_share','close':'USD/fixed_snapshot_split_adjusted_share','closeadj':'USD/fixed_snapshot_split_cashdiv_spinoff_adjusted_share','closeunadj':'USD/event_date_share','volume':'fixed_snapshot_split_adjusted_shares'}
    if n in units:x['normalized_unit']=units[n]
   typ=str(schema.field(n).type);sql='ARROW_ONLY_DECIMAL256' if 'decimal256' in typ else 'EXISTING_SQL_NOT_UPDATED_USE_ARROW';fields.append({'table':t,'source_field':n,'field_id':t+'.'+n,'Arrow_type':typ,'source_unit':x.get('source_unit',f['official_unit']),'normalized_unit':x.get('normalized_unit',f['official_unit']),'scale_power10_at_source_cleaning':x.get('scale_power10',0),'consumer_scale_power10':0,'conversion_confirmed':x.get('conversion_confirmed',True),'unit_version':spec.get('unit_version',spec.get('version')),'unit_role':x.get('unit_role',f['official_description']),'currency_basis':x.get('currency_basis'),'SQL_support':sql,'quality_version':quality_version,'no_automatic_issuer_security_bridge':True})
 assert len(tables)==14 and len(fields)==303 and len({x['field_id'] for x in fields})==303
 atomic_json(HERE/'catalog.json',{'version':VERSION,'status':'COMPLETE_TABLES_INTERFACE_CANDIDATE_PENDING_CONTROLLER','tables':tables,'source_total_rows':sum(x['rows'] for x in tables.values()),'G6_quality_registry':binding(G6/'active_quality_registry.json'),'no_data_copied':True,'stage5_signoff':None});atomic_json(HERE/'fields_303.json',fields)
 print('PASS catalog14 fields303 rows',sum(x['rows'] for x in tables.values()))
if __name__=='__main__':main()
