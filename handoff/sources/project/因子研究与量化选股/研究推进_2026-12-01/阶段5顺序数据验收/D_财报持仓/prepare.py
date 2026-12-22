import csv, hashlib, json
from pathlib import Path
from datetime import datetime, timezone
from html.parser import HTMLParser
import pyarrow.parquet as pq
OUT=Path(__file__).resolve().parent
ROOT=OUT.parents[3]
BOARD=ROOT/'因子研究与量化选股'
CONTROL=BOARD/'中控/新中控接手_2026-12-01'
DATA=BOARD/'研究数据/Sharadar全历史_2026-12-01'
def write(name,obj):
 (OUT/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
def binding(p):
 p=Path(p);return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
def main():
 dep=json.loads((CONTROL/'stage5_data_audit_v2/数据用途依赖盘点.json').read_text())
 cards={x['source_id']:x for x in json.loads((BOARD/'研究推进_2026-12-01/A_指标数据映射/support_matrix.json').read_text())}
 entries=[e for e in dep['entries'] if set(e['input_review_domains'])&{'FINANCIAL','HOLDINGS'}]
 fields=sorted({f.split('.')[1] for e in entries for f in e['required_table_fields'] if f.startswith('fundamentals.')})
 schema=list(csv.DictReader((BOARD/'研究数据/Sharadar全量资源交付复核_2026-12-01/字段与类型.csv').open(encoding='utf-8-sig')))
 fieldcards=[]
 for f in fields:
  s=next(x for x in schema if x['table']=='fundamentals' and x['field']==f)
  fieldcards.append({**s,'uses':[e['source_id'] for e in entries if 'fundamentals.'+f in e['required_table_fields']]})
 write('field_demand.json',fieldcards)
 write('entry_demand.json',[{**e,'required_author_fields':cards[e['source_id']]['required_fields'],'input_bindings':cards[e['source_id']]['input_bindings'],'definition':cards[e['source_id']]['definition'],'source_evidence':cards[e['source_id']]['evidence_paths'],'source_version':cards[e['source_id']]['source_version']} for e in entries])
 footers={}
 for table in ['fundamentals','holdings','holdings_ticker']:
  p=DATA/'clean'/f'{table}.parquet';f=pq.ParquetFile(p)
  cols=sorted(set(fields+['ticker','calendardate','lastupdated','fxusd','sharefactor','sharesbas','shareswa','revenueusd','netinccmnusd','debtusd','equityusd','prefdivis','netincnci'])) if table=='fundamentals' else (['date','ticker','shrunits','shrvalue','shrholders','totalvalue'] if table=='holdings_ticker' else [])
  compressed=sum(f.metadata.row_group(i).column(j).total_compressed_size for i in range(f.num_row_groups) for j,n in enumerate(f.schema.names) if n in cols)
  footers[table]={'path':str(p.resolve()),'bytes':p.stat().st_size,'mtime_ns':p.stat().st_mtime_ns,'rows':f.metadata.num_rows,'row_groups':f.num_row_groups,'columns':f.schema.names,'projected_columns':cols,'estimated_compressed_column_bytes':compressed,'existing_audit':binding(DATA/'clean'/f'{table}.audit.json')}
 write('source_footers.json',footers)
 write('scan_plan.json',{'version':'D5.1','created_at_utc':datetime.now(timezone.utc).isoformat(),'scope':'stage5 data cleaning and use audit only; no factor/score/labels/effects','necessity':'Existing full fundamental QC covered keys and assets only, not the 57 demanded fields, units or quarter/TTM consistency. One projected row-group scan supplies per-dimension/year/field and ticker coverage and small local data-boundary checks.','source_binding':'source_footers.json + existing audit hashes; no large-file rehash','inputs':footers,'execution':'fundamentals and small holdings_ticker projection only; per-row-group atomic JSON checkpoints. Completed checkpoints reused after size/mtime/footer binding check; no duplicate full scan. No full cleaned table written.','holdings_no_scan_reason':'83,882,817 rows have no filing/public/amendment dates in actual footer. All three historical-PIT uses already blocked. Numeric full scan cannot cure this and is unnecessary. Existing strict parse/key audit preserved.','outputs':['scan_parts/*.json','financial_coverage.csv','financial_ticker_coverage.csv','real_boundary_samples.json','structural_checks.json'],'no_external_rows':True})
 write('task_scope.json',{'version':'D5.1','status':'IN_PROGRESS_NOT_CONTROLLER_ACCEPTED','authorization':'controller D5 fresh stage5 delegation; latest replacement AGENTS 2026-12-01','directory':str(OUT),'formal_project_state':str(CONTROL/'推进状态.json'),'entry_count':len(entries),'fundamental_entry_count':sum('FINANCIAL'in e['input_review_domains'] for e in entries),'holdings_entry_count':sum('HOLDINGS'in e['input_review_domains'] for e in entries),'fundamental_fields':len(fields),'forbidden':['new factor values','scores','labels','IC','groups','backtest','stages6-12','old-task resumption'],'record_tool':'Local task evidence only; Beacon integration/version not verified. Controller owns sole formal project state.'})
 class Parser(HTMLParser):
  def __init__(self):super().__init__();self.a=[];self.skip=0
  def handle_starttag(self,t,a):
   if t in ('style','script'):self.skip+=1
  def handle_endtag(self,t):
   if t in ('style','script'):self.skip-=1
  def handle_data(self,s):
   if not self.skip and s.strip():self.a.append(s.strip())
 for n in ['fundamentals','holdings','holdings-ticker']:
  p=Parser();p.feed((DATA/'source_docs'/f'docs_{n}.html').read_text());(OUT/f'public_docs_{n}.txt').write_text('\n'.join(p.a)+'\n')
 inputs=[CONTROL/'新流程阶段标准_v2.json',CONTROL/'推进状态.json',CONTROL/'问题台账.json',CONTROL/'stage5_data_audit_v2/数据用途依赖盘点.json',BOARD/'研究推进_2026-12-01/A_指标数据映射/support_matrix.json',BOARD/'研究数据/Sharadar全量资源交付复核_2026-12-01/字段与类型.csv',ROOT/'AGENTS.md',Path('/Users/LOCAL_USER/.codex/AGENTS.md'),BOARD/'AGENTS.md',ROOT/'总体规划与验收标准.md']
 inputs+=list((DATA/'source_docs').glob('docs_*fundamentals*'))+list((DATA/'source_docs').glob('docs_holdings*'))
 write('input_manifest.json',{'created_at_utc':datetime.now(timezone.utc).isoformat(),'bindings':[binding(p) for p in inputs],'large_sources':'footer and existing audited hash receipts only; not rehashed'})
 print(json.dumps({'entry_count':len(entries),'fields':len(fields),'scan_compressed_bytes':{t:v['estimated_compressed_column_bytes'] for t,v in footers.items()}},ensure_ascii=False))
if __name__=='__main__':main()
