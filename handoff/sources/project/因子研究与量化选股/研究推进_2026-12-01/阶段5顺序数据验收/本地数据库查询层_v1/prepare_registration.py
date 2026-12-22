"""Read immutable footers and A's committed whitelist; no fact-body scan or A writes."""
import sys,json,csv,hashlib
from pathlib import Path
from datetime import datetime,timezone
import pyarrow.parquet as pq
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;STAGE=P.parent;BOARD=STAGE.parents[1];DATA=BOARD/'研究数据/Sharadar全历史_2026-12-01';COMMON=STAGE/'全局公共清洗实现_v1';PROD=COMMON/'production'
TABLES=['actions','daily','descriptions','events','fundamentals','funds','holdings','holdings_investor','holdings_ticker','insiders','metrics','sp500','stocks','tickers']
def digest(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def smallbind(p):p=Path(p);return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':digest(p)}
def footer(p):
 p=Path(p).resolve();f=pq.ParquetFile(p);return {'path':str(p),'bytes':p.stat().st_size,'mtime_ns':p.stat().st_mtime_ns,'rows':f.metadata.num_rows,'row_groups':f.num_row_groups,'fields':[{'name':x.name,'arrow_type':str(x.type),'decimal_precision':x.type.precision if hasattr(x.type,'precision')else None,'decimal_scale':x.type.scale if hasattr(x.type,'scale')else None}for x in f.schema_arrow]}
def main():
 dictionary=BOARD/'研究数据/Sharadar全量资源交付复核_2026-12-01/字段与类型.csv';cols=list(csv.DictReader(dictionary.open(encoding='utf-8-sig')));raw={}
 for t in TABLES:
  f=footer(DATA/'clean'/f'{t}.parquet');audit=json.loads((DATA/'clean'/f'{t}.audit.json').read_text());assert f['rows']==audit['rows_after'] and all(x['arrow_type']=='string'for x in f['fields']);raw[t]={**f,'archive_status':'RAW_ARCHIVE_NOT_TYPED','source_snapshot_id':'sharadar-full-history-2026-12-01-fixed-snapshot','audit':smallbind(DATA/'clean'/f'{t}.audit.json'),'source_parquet_sha256_from_existing_audit':audit['parquet_sha256'],'source_rows_before':audit['rows_before'],'candidate_keys':audit['primary_keys']}
 store=BOARD/'研究推进_2026-12-01/B_数据适配/full_daily_v1/store';manifest=json.loads((store/'manifest.json').read_text());assert manifest['status']=='COMPLETE'and manifest['data_complete']and manifest['timestamp_repair']['status']=='PASS'
 mapped=[footer(x['path'])for x in manifest['partitions']];quarantine=footer(manifest['quarantine']['path']);assert len(mapped)==64 and sum(x['rows']for x in mapped)==45634071 and quarantine['rows']==1289 and sum(x['rows']for x in mapped)+quarantine['rows']==raw['stocks']['rows']
 for f,receipt in zip(mapped,manifest['partitions']):assert f['rows']==receipt['rows']and f['bytes']==receipt['bytes']
 g2root=STAGE/'G2_既有行情来源覆盖核查/evidence_v1';g2=json.loads((g2root/'overlay_relations.json').read_text());overlay=footer(g2['overlay']['path']);pre=footer(g2['preunit']['path']);assert overlay['rows']==1234 and pre['rows']==55 and g2['new_source_facts']==0 and g2['exact_quarantine_partition']
 accepted=BOARD/'中控/新中控接手_2026-12-01/G2_来源编号覆盖中控验收_v1.json';assert json.loads(accepted.read_text())['status']=='PASS_ADOPTED_STOCK_SOURCE_ORDINAL_COVERAGE_ONLY'
 # Reuse A's own read-only whitelist/binding validator. Never glob attempts.
 sys.path.insert(0,str(COMMON));from storage import committed_parts
 start=digest(PROD/'catalog.json');catalog=json.loads((PROD/'catalog.json').read_text());cleaned={};pending={}
 for t,entry in catalog['tables'].items():
  if entry['status']!='COMPLETE':pending[t]={'status':entry['status'],'reason':'A_TABLE_NOT_COMPLETE_NO_VIEW_REGISTERED'};continue
  try:
   spec,state,paths=committed_parts(PROD,t,True)
   cleaned[t]={'status':'COMPLETE_WHITELIST_VERIFIED','spec':spec,'state_binding':smallbind(PROD/entry['state_path']),'completed_at':state['completed_at'],'parts':[footer(x)for x in paths],'committed_refs':state['committed_parts'],'global_key_flags':state['global_key_flags'],'global_key_qc':state['global_key_qc'],'source_rows':entry['source_rows']}
  except Exception as e:pending[t]={'status':'PENDING_BINDING_CHECK','reason':str(e)}
 stable=digest(PROD/'catalog.json')==start
 if not stable:
  pending.update({t:{'status':'PENDING_CATALOG_GENERATION_CHANGED','reason':'A catalog changed during readonly preparation; no cleaned views attached from mixed generation'}for t in cleaned});cleaned={}
 plan={'version':'local-duckdb-query.1','created_at_utc':datetime.now(timezone.utc).isoformat(),'raw':raw,'field_dictionary':cols,'dictionary_binding':smallbind(dictionary),'typed_stock':{'manifest':smallbind(store/'manifest.json'),'units':manifest['units'],'mapped':mapped,'quarantine':quarantine,'old_float64_scope':'existing accepted B typed floats, not new exact monetarydecimal conversion','availability':'ASSUMED_NEXT_SESSION_CLOSE_NOT_VERIFIED_VENDOR_PUBLICATION'},'candidate_identity':{'ordinary_overlay':overlay,'preseparation':pre,'G2_acceptance':smallbind(accepted),'relations':smallbind(g2root/'overlay_relations.json'),'fact_append_count':0,'namespace':'supplement existing source_row_id only; not extra facts'},'native_reference':smallbind(BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/security_master_native.csv'),'A':{'production_root':str(PROD.resolve()),'catalog_binding':smallbind(PROD/'catalog.json'),'catalog_generation_stable':stable,'cleaned':cleaned,'pending':pending,'global_complete':catalog['status']=='COMPLETE','registration_rule':'only A own committed_parts(require_complete=True) verified refs; no attempt directory glob'},'exact_type_policy':'Decimal precision>38: noDOUBLE exposure asnormalized numeric. Exact raw source strings may be projected, but casting already convertedDOUBLE toVARCHAR is forbidden.'}
 (P/'registration_plan.json').write_text(json.dumps(plan,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'raw_tables':len(raw),'raw_footer_rows':sum(x['rows']for x in raw.values()),'typed_stock_source_rows':sum(x['rows']for x in mapped)+quarantine['rows'],'A_complete_tables':list(cleaned),'A_pending_tables':list(pending),'A_stable':stable},ensure_ascii=False))
if __name__=='__main__':main()
