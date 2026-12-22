"""Read small manifests, ZIP directories/CSV headers and Parquet footers only."""
from pathlib import Path
import json,csv,hashlib,zipfile,collections
from html.parser import HTMLParser
import pyarrow.parquet as pq
OUT=Path(__file__).resolve().parent
SRC=OUT.parent/'Sharadar全历史_2026-12-01'
CTRL=SRC.parents[1]/'中控/Sharadar完整包云端元数据独立验收.json'
def get(name):return json.loads((SRC/name).read_text())
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def write(name,x):(OUT/name).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
class Tables(HTMLParser):
 def __init__(self):super().__init__();self.row=None;self.cell=None;self.skip=0;self.rows=[]
 def handle_starttag(self,t,a):
  if t in ['style','script']:self.skip+=1
  if t=='tr':self.row=[]
  if t in ['td','th'] and self.row is not None:self.cell=[]
 def handle_endtag(self,t):
  if t in ['style','script']:self.skip-=1
  if t in ['td','th'] and self.cell is not None:self.row.append(' '.join(x for x in self.cell if x));self.cell=None
  if t=='tr' and self.row is not None:self.rows.append(self.row);self.row=None
 def handle_data(self,d):
  if not self.skip and self.cell is not None:self.cell.append(d.strip())
parser=Tables();parser.feed((SRC/'source_docs/subscribe.html').read_text())
bundles=[r for r in parser.rows if len(r)==5 and r[:2]==['Bundle','Full History']]
assert len(bundles)==1
expected=[s.strip() for s in bundles[0][4].split(',')]
download=get('download_manifest.json');dedup=get('dedup_manifest.json');ind=get('independent_readback.json')
pk=get('primary_keys.json');freeze=get('FROZEN_DELIVERY.json');packages=get('package_manifest.json')
dm={r['table']:r for r in download['tables']};dd={r['table']:r for r in dedup['tables']};ir={r['table']:r for r in ind['tables']}
with (SRC/'field_dictionary.csv').open() as f:fielddict=list(csv.DictReader(f))
field_by=collections.defaultdict(list)
for f in fielddict:field_by[f['table']].append(f)
purpose={
'descriptions':('字段/单位/主键、动作和事件码字典','元数据；不能当行情'),
'tickers':('证券主数据、permaticker、类股、当前类别/交易所、历史关系参考','当前元数据不是完整历史资格区间；permaticker不是PERMNO'),
'fundamentals':('公司财报及派生财务字段，AR与MR六维度','主要普通股类覆盖；AR date为申报日粒度，非盘中可用时间；MR不能无条件回填PIT'),
'daily':('每日市值、EV、估值比率','不是日OHLCV，价格表是stocks/funds'),
'actions':('上市退出、代码/交易所/SIC变更、拆分分红、并购分拆','事件表不保证每个终止现金流完整；CVR官方明确不含'),
'events':('公司重大事项事件码','重大事项标记不等于完整公告原文或分析师预期'),
'sp500':('S&P500历史成分事件/记录','不是Nasdaq交易所或Nasdaq100股票池'),
'stocks':('存续和退出美股日OHLCV及不同调整收盘','open/high/low/close/volume为拆股调整；closeunadj与closeadj另列，不直接假定全套原始OHLCV'),
'funds':('基金/ETF等日行情及调整收盘','非普通股候选池；归档保留，不强制纳入当前股票研究'),
'metrics':('价格衍生统计/特征指标','不代替原始行情；窗口、尺度、算法需按字段解释适配'),
'insiders':('内部人交易/持股申报资料','交易日期与申报可用日期不同，主体及交易类型需适配'),
'holdings':('机构申报持仓逐证券记录','季度持仓日不是公开时点，申报/修订与securitytype需适配'),
'holdings_ticker':('按证券聚合机构持仓统计','聚合覆盖与实际申报时点不自动等同投资者当时可知'),
'holdings_investor':('按投资者聚合持仓统计','投资者ID不是证券ID；聚合不代替原始持仓')}
frozenchecks=[]
for r in freeze['files']:
 p=SRC/r['path'];present=p.is_file();same=present and p.stat().st_size==r['bytes']
 metadata=not r['path'].startswith(('raw/','clean/','deliverables/'))
 check={'path':str(p),'exists_now':present,'expected_bytes':r['bytes'],'actual_bytes':p.stat().st_size if present else None,'size_match':same,'frozen_sha256':r['sha256'],'hash_basis':'prior_controller_82_file_sha256_attestation','current_sha256_recomputed':metadata,'current_metadata_sha256_match':sha(p)==r['sha256'] if metadata and present else None}
 frozenchecks.append(check)
packagechecks=[]
for pack in packages:
 p=SRC/'deliverables'/pack['name']
 with zipfile.ZipFile(p) as z:actual={i.filename:i for i in z.infolist()}
 checks=[]
 for m in pack['members']:
  i=actual.get(m['path']);checks.append({'member':m['path'],'expected_bytes':m['bytes'],'zip_directory_bytes':i.file_size if i else None,'matches':bool(i and i.file_size==m['bytes'])})
 packagechecks.append({'name':pack['name'],'path':str(p),'expected_bytes':pack['bytes'],'actual_bytes':p.stat().st_size,'historical_sha256':pack['sha256'],'current_full_hash_recomputed':False,'prior_full_crc_pass':pack['zip_crc_verified'],'current_directory_count':len(actual),'manifest_member_count':len(pack['members']),'all_expected_members_match':all(c['matches'] for c in checks),'unexpected_members':sorted(set(actual)-{m['path'] for m in pack['members']}),'members':checks})
rows=[]
for table in expected:
 d=dm[table];a=dd[table];old=ir[table];raw=SRC/'raw'/f'{table}.zip';clean=SRC/'clean'/f'{table}.parquet'
 with zipfile.ZipFile(raw) as z:
  entries=z.infolist();member=next(i for i in entries if i.filename==f'{table}.csv')
  with z.open(member) as f:header=next(csv.reader([f.readline().decode('utf-8-sig').rstrip('\r\n')]))
 raw_record=next(i for i in d['members'] if i['name']==member.filename)
 pf=pq.ParquetFile(clean);cols=pf.schema_arrow.names;types={f.name:str(f.type) for f in pf.schema_arrow}
 documented=[f['indicator'] for f in field_by[table]]
 sample=old['source_sample_checks']
 raw_ok=raw.stat().st_size==d['bytes'] and member.file_size==raw_record['bytes'] and member.CRC==raw_record['crc32']
 clean_ok=clean.stat().st_size==a['parquet_bytes'] and pf.metadata.num_rows==a['rows_after'] and cols==a['columns'] and header==cols
 row={'table':table,'purpose':purpose[table][0],'resource_status':'PRESENT_FULL_SNAPSHOT' if raw_ok and clean_ok else 'RETURN','official_in_full_bundle':True,'download_history':d['history'],'download_status':d['status'],'requested_at_utc':d['requested_at'],'completed_at_utc':d['completed_at'],'raw_path':str(raw),'raw_bytes':raw.stat().st_size,'raw_sha256_prior':d['sha256'],'csv_member':member.filename,'csv_bytes':member.file_size,'csv_crc_directory_matches_prior':member.CRC==raw_record['crc32'],'parquet_path':str(clean),'parquet_bytes':clean.stat().st_size,'parquet_sha256_prior':a['parquet_sha256'],'rows_from_footer_now':pf.metadata.num_rows,'rows_prior_before':a['rows_before'],'rows_prior_after':a['rows_after'],'fields_count':len(cols),'fields':cols,'parquet_types':types,'primary_keys':pk[table],'documented_field_count':len(documented),'undocumented_actual_fields':sorted(set(cols)-set(documented)),'documented_not_present_fields':sorted(set(documented)-set(cols)),'date_ranges_prior_full_scan':a['date_ranges'],'date_range_evidence_status':'Reused prior full CSV parse; current audit does not scan values','old_independent_rowcount_pass':old['counts_match'],'old_raw_to_parquet_sample_rows':len(sample),'old_raw_to_parquet_samples_all_fields_pass':all(sample),'prior_exact_duplicate_rows_removed':a['exact_duplicate_rows_removed'],'prior_missing_key_rows':a['missing_key_rows'],'prior_conflicting_key_groups_preserved':a['conflicting_key_groups_preserved'],'current_checks_pass':raw_ok and clean_ok,'raw_package':packages[0]['name'],'clean_package':packages[1]['name'],'research_adaptation_boundary':purpose[table][1],'documented_unpopulated_fields':[f['indicator'] for f in field_by[table] if 'not populated' in f['description'].lower()]}
 rows.append(row)
docs=get('source_docs/source_manifest.json');docschecks=[]
for d in docs:
 p=SRC/'source_docs'/d['name'];docschecks.append({'path':str(p),'official_url':d['url'],'expected_bytes':d['bytes'],'exists':p.is_file(),'size_matches':p.is_file() and p.stat().st_size==d['bytes'],'current_sha256_matches':p.is_file() and sha(p)==d['sha256'],'sha256':d['sha256']})
cloud=get('drive_receipts/full_archives_verified.json');controller=json.loads(CTRL.read_text())
cloudrows=[]
for i,(pack,rec) in enumerate(zip(packages,cloud['files'])):
 role='raw' if '_raw.' in pack['name'] else 'clean'
 cr=next(x for x in controller['files'] if x['id']==rec['id'])
 cloudrows.append({'role':role,'id':rec['id'],'url':'https://example.invalid/private-resource'+rec['id']+'/view','title':rec['title'],'recorded_size':int(rec['size']),'matches_local_archive_size':int(rec['size'])==(SRC/'deliverables'/pack['name']).stat().st_size,'matches_pack_manifest_hash_reference':cloud['local_sha256'][role]==pack['sha256'],'parents':rec['parent_ids'],'shared_at_receipt':rec['shared'],'controller_metadata_match':all(rec[k]==cr[k] for k in ['id','title','size','parent_ids','shared']),'cloud_full_sha256_verified':False,'live_drive_requeried_this_audit':False,'verification_scope':'reused saved upload and independent controller metadata receipts; no browser/connector cloud request'})
coverage=get('coverage_samples.json');groups=coverage['current_metadata_only']
security={'source':'coverage_samples.json current_metadata_only; original query filters tickers.table=stocks','stock_metadata_records':sum(r['records'] for r in groups),'active_metadata_records':sum(r['records'] for r in groups if r['isdelisted']=='N'),'delisted_metadata_records':sum(r['records'] for r in groups if r['isdelisted']=='Y'),'current_nasdaq_metadata_records':sum(r['records'] for r in groups if r['exchange']=='NASDAQ'),'category_exchange_groups':len(groups),'distinct_historical_securities_each_data_table':'Not recomputed; neither row totals nor current exchange counts prove continuous qualified historical universe','financial_dimensions':coverage['financial_dimensions'],'observed_action_type_count':len(coverage['action_types']),'documented_action_type_count':len(field_by['actiontypes']),'documented_event_code_count':len(field_by['eventcodes'])}
sources=[SRC/n for n in ['FROZEN_DELIVERY.json','download_manifest.json','independent_readback.json','dedup_manifest.json','coverage_samples.json','package_manifest.json','delivery_status.json','controller_acceptance.json','controller_final_handoff.json','drive_receipts/full_archives_verified.json','drive_receipts/index_files_verified.json','source_docs/source_manifest.json','field_dictionary.csv']]+[CTRL]
sourcehashes={str(p):sha(p) for p in sources}
result={'audit_version':'1.0.0','source_snapshot':'Sharadar_FullHistory_20261201','source_directory':str(SRC),'official_resource_reference':'Saved official subscribe Full History Bundle row and 14 TABLE-DESCRIPTIONS rows, not a live billing entitlement query','expected_tables':expected,'table_records':rows,'package_checks':packagechecks,'frozen_82_file_checks':frozenchecks,'official_document_checks':docschecks,'cloud_archive_evidence':cloudrows,'security_coverage_prior_evidence':security,'input_metadata_sha256_current':sourcehashes,'legacy_status_resolution':{'frozen_cloud_status':freeze['cloud_status'],'later_status':get('delivery_status.json')['status'],'later_cloud_receipt':cloud['status'],'controller_cloud_status':controller['status'],'note':'Frozen upload-pending records predate successful receipts; retain frozen record, use later sidecars for current delivery evidence.'},'execution_limits':{'data_full_scans':False,'large_file_rehashes':False,'downloads':False,'cloud_writes':False,'browser_used':False,'credential_read':False,'source_modifications':False,'factor_computation':False}}
write('resource_review_manifest_v1.json',result)
flat=[]
for r in rows:
 flat.append({k:(json.dumps(v,ensure_ascii=False) if isinstance(v,(dict,list)) else v) for k,v in r.items() if k not in ['parquet_types','fields']})
with (OUT/'完整性矩阵.csv').open('w',encoding='utf-8-sig',newline='') as f:
 w=csv.DictWriter(f,fieldnames=list(flat[0]));w.writeheader();w.writerows(flat)
with (OUT/'字段与类型.csv').open('w',encoding='utf-8-sig',newline='') as f:
 w=csv.DictWriter(f,fieldnames=['table','field','parquet_type','description','unit']);w.writeheader()
 for r in rows:
  doc={x['indicator']:x for x in field_by[r['table']]}
  for c in r['fields']:w.writerow({'table':r['table'],'field':c,'parquet_type':r['parquet_types'][c],'description':doc.get(c,{}).get('description','未在同表字段词典找到'),'unit':doc.get(c,{}).get('unittype','未在同表字段词典找到')})
checks={'expected_table_count':len(expected),'present_tables':len(rows),'all14_current_structural_checks_pass':all(r['current_checks_pass'] for r in rows),'all14_dictionary_fields_exact':all(not r['undocumented_actual_fields'] and not r['documented_not_present_fields'] for r in rows),'frozen_file_count':len(frozenchecks),'frozen_all_sizes_match':all(r['size_match'] for r in frozenchecks),'small_frozen_metadata_hashes_recomputed':sum(r['current_sha256_recomputed'] for r in frozenchecks),'small_frozen_metadata_hashes_match':all(r['current_metadata_sha256_match'] for r in frozenchecks if r['current_sha256_recomputed']),'package_directories_match':all(r['all_expected_members_match'] and not r['unexpected_members'] for r in packagechecks),'source_docs_count':len(docschecks),'source_docs_hashes_match':all(r['current_sha256_matches'] for r in docschecks),'drive_saved_receipts_match':all(r['matches_local_archive_size'] and r['controller_metadata_match'] and r['matches_pack_manifest_hash_reference'] for r in cloudrows),'raw_bytes':sum(r['raw_bytes'] for r in rows),'csv_uncompressed_bytes':sum(r['csv_bytes'] for r in rows),'parquet_bytes':sum(r['parquet_bytes'] for r in rows),'rows':sum(r['rows_from_footer_now'] for r in rows),'table_fields':sum(r['fields_count'] for r in rows),'all_populated_documented_fields_present':all(not r['undocumented_actual_fields'] and set(r['documented_not_present_fields'])<=set(r['documented_unpopulated_fields']) for r in rows),'frozen_manifest_matches_prior_controller_reference':sha(SRC/'FROZEN_DELIVERY.json')==controller['prior_local_fixed_sha256'],'new_full_hash_assertion':False}
write('check_result.json',checks)
print(json.dumps(checks,ensure_ascii=False))
print('field mismatches',[(r['table'],r['undocumented_actual_fields'],r['documented_not_present_fields']) for r in rows if r['undocumented_actual_fields'] or r['documented_not_present_fields']])
for r in rows:print(r['table'],r['rows_from_footer_now'],r['date_ranges_prior_full_scan'])
