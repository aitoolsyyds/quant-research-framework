from pathlib import Path
import csv,json,hashlib,zipfile,io,datetime,collections
import pyarrow.parquet as pq
from bs4 import BeautifulSoup
O=Path(__file__).resolve().parent;R=O.parents[2];DATA=R/'研究数据/Sharadar全历史_2026-12-01';DICT=R/'研究数据/Sharadar全量资源交付复核_2026-12-01/字段与类型.csv';M=R/'中控/新中控接手_2026-12-01';inputs=[]
def J(p):inputs.append(p);return json.loads(p.read_text())
def S(n,x):(O/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
inputs.append(DICT);allfields=list(csv.DictReader(DICT.open(encoding='utf-8-sig')));assert len(allfields)==303;tables=['descriptions','tickers','sp500'];dictionary={(z['table'],z['field']):(i+2,z) for i,z in enumerate(allfields)}
reusepaths={'identity_summary':R/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/source_identity_action_summary.json','identity_source':R/'研究数据/Sharadar研究适用性审查_2026-12-01/build_source_map.py','exact_id_guard':R/'研究推进_2026-12-01/B_数据适配/size_adapter_v1_1/adapter.py','qualification_receipt':M/'B5_行情资格规模中控验收_v1.json','overlay_receipt':M/'B5_缺价映射增量中控验收_v1.json','overlay_mapping':R/'研究推进_2026-12-01/阶段5顺序数据验收/B_行情资格规模/missing_prices_increment_v1/mapping_contract.json','dedup_source':DATA/'deduplicate.py'}
identity=J(reusepaths['identity_summary']);brec=J(reusepaths['qualification_receipt']);overlay=J(reusepaths['overlay_receipt']);overlaymap=J(reusepaths['overlay_mapping']);inputs += [reusepaths['identity_source'],reusepaths['exact_id_guard'],reusepaths['dedup_source']]
for p in [Path('/Users/LOCAL_USER/.codex/AGENTS.md'),R.parent/'AGENTS.md',R/'AGENTS.md',R.parent/'总体规划与验收标准.md']:inputs.append(p)
footers=[];tablecontracts=[];contracts=[];docnotes=[]
# Explicit semantics per source field. This generates contracts only, not a second parsing library.
SPECS={
'descriptions':{
 'table':('table_code_text','utf8 nullable','指示器所属源表代码；不是股票ticker或表内数据值类型','identifier'),
 'indicator':('indicator_code_text','utf8 nullable','该表字段/指标代码；只在(table,indicator)命名空间内唯一','identifier'),
 'isfilter':('documented_filter_flag','bool nullable','元数据声明是否可API过滤，不证明某行数据清洗/可用性','bool'),
 'isprimarykey':('documented_key_flag','bool nullable','元数据声明候选主键字段，不代替全表唯一性检查','bool'),
 'title':('documentation_title','utf8 nullable','指标展示名称，非机器主键','text'),
 'description':('documentation_prose','utf8 nullable','字段定义说明，保留换行/标点/公式；不是数值列','text'),
 'unittype':('unit_annotation_text','utf8 nullable','文档单位标注；不由currency/date/Y-N等文本统一推定全表值类型、币种或缩放','unitdoc')},
 'tickers':{
 'table':('reference_table_namespace','utf8 nullable','元数据所属表；同ticker/permaticker跨表重复合法；holdings_investor为投资者引用，不当股票类股','identifier'),
 'permaticker':('native_metadata_identifier_text','utf8 raw + nullable int64 security-ID view with checked range','证券上下文为稳定native类股ID，不是发行人/CIK/PERMNO；非证券表保留实体上下文，不自动生成股票security_id','nativeid'),
 'ticker':('vendor_snapshot_security_identifier','utf8 nullable','供应商当前规范ticker；回收ticker可加数字，不能按原交易符号字符串跨历史混接','identifier'),
 'name':('snapshot_issuer_display_name','utf8 nullable','当前发行人名称标签；不同类股可同名，不据名称合并','text'),
 'exchange':('snapshot_primary_exchange_code','utf8 nullable','快照主上市地，非逐日历史场所或公告时点；既有事件重建只在已验假设范围复用','enumtext'),
 'isdelisted':('snapshot_delisted_flag','bool nullable','当前已退市状态；不代表历史各日均退市、退出对价、最后交易日或法律注销日','bool'),
 'category':('snapshot_issuer_filing_security_category','utf8 nullable','源发行/申报/证券类别标签；发行人ADR/foreign类别不等每类证券ADR证明，不凭类别独立完成历史普通股资格','enumtext'),
 'cusips':('CUSIP_identifier_sequence','utf8 raw + nullable list<utf8> view','源明确空格分隔多CUSIP；保留顺序、前导零、大小写与重复；不当数字','idlist'),
 'siccode':('snapshot_SIC_code_text','utf8 nullable','SIC代码字符串；可选4位ASCII数字校验不改值、不补零；当前SIC不等历史known分类','sic'),
 'sicsector':('snapshot_SIC_sector_label','utf8 nullable','由SIC推导的当前部门标签，不等历史标签完整链','text'),
 'sicindustry':('snapshot_SIC_industry_label','utf8 nullable','由SIC推导的当前行业标签，不与历史生效版本静默等同','text'),
 'figi':('FIGI_identifier_sequence','utf8 raw + nullable list<utf8> view','可能Composite或non-composite FIGI，源明确多值空格分隔；退市覆盖不全；不单凭相同issuer映射错接类股','idlist'),
 'famaindustry':('snapshot_French48_industry_label','utf8 nullable','按SIC构造的当前分类；不提供历史时点行业known证据','text'),
 'sector':('snapshot_sector_approx_GICS_label','utf8 nullable','SIC近似GICS分类，不是已核原生GICS历史序列','text'),
 'industry':('snapshot_industry_approx_GICS_label','utf8 nullable','SIC近似GICS行业，不能回填所有历史日期','text'),
 'scalemarketcap':('maximum_observed_marketcap_bucket_text','utf8 nullable','实验性的历史最大观察市值分档；不能当某历史时点市值或用于过去规模筛选','enumtext'),
 'scalerevenue':('maximum_observed_annual_revenue_bucket_text','utf8 nullable','实验性的历史最大年度收入分档；不能用于历史点时分组','enumtext'),
 'relatedtickers':('unverified_related_identifier_collection','utf8 nullable; tokenization deferred unless format proven','包含旧ticker及不同类股；关系边不等同一证券，不作无条件并表/收益拼接','related'),
 'currency':('table_scoped_snapshot_currency_label','utf8 nullable','fundamentals为功能报告币种；stocks/funds为价格币种；快照标签不证明历史币种恒定，不自动FX换算','currency'),
 'location':('snapshot_SEC_registered_location','utf8 nullable','SEC注册地点自由文本，不自动当总部/风险国家/ISO国别','text'),
 'lastupdated':('snapshot_metadata_update_date','date32 nullable','数据库条目最近更新日，非首次公告/日内可用时间','date'),
 'firstadded':('vendor_coverage_first_added_date','date32 nullable','供应商首次纳入覆盖日期，非IPO/上市或当时可交易开始','date'),
 'firstpricedate':('first_available_price_coverage_date','date32 nullable','源首个行情观察日期，明确不是IPO/上市日期；源EOD起点1997-12-31造成左截断','date'),
 'lastpricedate':('last_available_price_coverage_date','date32 nullable','源最近行情观察日，非自动法律退市/注销或退出对价证据','date'),
 'firstquarter':('first_available_fiscal_quarter_end','date32 nullable','源首个可用财报季度覆盖，不是该报告公告或first-known时刻','date'),
 'lastquarter':('last_available_fiscal_quarter_end','date32 nullable','源最后财报季度覆盖，不是当时最后已知公告','date'),
 'secfilings':('SEC_filings_URL_text','utf8 nullable','公开SEC链接可带CIK；CIK候选是发行人键，不转native类股键；只记录URL不访问','url'),
 'companysite':('company_URL_text','utf8 nullable','网站URL保留路径/查询大小写；不是身份相同或网址可访问性证明','url')},
 'sp500':{
 'date':('action_dependent_membership_date','date32 nullable','added/removed为生效日而非公告；historical为季末快照；current为源刷新日；无开收盘精度','eventdate'),
 'action':('SP500_record_kind','utf8 enum + unknown_raw','current/added/removed/historical分别保留，不把快照行混成事件','spaction'),
 'ticker':('current_vendor_security_identifier_for_historical_record','utf8 nullable','历史记录也重接当前Sharadar标识；通过table-scoped冻结身份对账native，不宣称是历史交易ticker','identifier'),
 'name':('current_vendor_issuer_name_for_record','utf8 nullable','历史日期行也可能当前名称标签，不作当年名称证据','text'),
 'contraticker':('optional_paired_membership_counter_ticker','utf8 nullable + missing_kind','added行对方为移除者，removed对方为加入者；不适用时源N/A，不是合并/现金接收证券映射','contra'),
 'contraname':('optional_paired_current_counter_name','utf8 nullable + missing_kind','对方当前名称；N/A时不适用，非未来known名称','contra'),
 'note':('SP500_change_annotation','utf8 nullable','指数变动或不同类股说明自由文本；不凭文字造退出收益/历史Nasdaq资格','text')}}
MISSING='仅源真正null或空串标SOURCE_NULL/EMPTY；不使用pandas默认NA词表；原始值逐字保存。仅字段专用N/A不适用规则可生成typed null及missing_kind。NA/NULL/Nan/None等非空文本不全局视缺失。'
for table in tables:
 p=DATA/'clean'/f'{table}.parquet';inputs.append(p);pf=pq.ParquetFile(p);meta=pf.metadata;audit=J(DATA/'clean'/f'{table}.audit.json');receipt=J(DATA/'evidence'/f'{table}.json');archive=DATA/'raw'/f'{table}.zip';inputs.append(archive)
 with zipfile.ZipFile(archive) as z:
  members=[{'name':i.filename,'compressed_bytes':i.compress_size,'uncompressed_bytes':i.file_size,'central_directory_crc32':i.CRC} for i in z.infolist()]
  assert len(members)==1 and members[0]['name']==table+'.csv'
  with z.open(table+'.csv') as stream:header=next(csv.reader(io.TextIOWrapper(stream,encoding='utf-8-sig',newline='')))
 assert header==pf.schema_arrow.names==audit['columns'];assert meta.num_rows==audit['rows_after'];assert all(str(f.type)=='string' for f in pf.schema_arrow)
 footer={'table':table,'archive':str(archive),'zip_central_directory':members,'CSV_header_only_read':header,'source_full_CRC_currently_rechecked':False,'prior_full_CRC_receipt':receipt,'parquet':str(p),'actual_footer':{'rows':meta.num_rows,'row_groups':meta.num_row_groups,'columns':meta.num_columns,'serialized_footer_bytes':meta.serialized_size,'schema':[{'name':f.name,'physical_type':str(f.type),'nullable':f.nullable} for f in pf.schema_arrow]},'prior_audit':audit,'source_row_ordinal_present': 'source_row_ordinal' in pf.schema_arrow.names,'full_table_data_scanned_now':False};footers.append(footer)
 doc=DATA/'source_docs'/f'docs_{table}.html';inputs.append(doc);soup=BeautifulSoup(doc.read_text(),'html.parser')
 for e in soup(['script','style','nav','header','footer']):e.decompose()
 text=soup.get_text(' ',strip=True);docnotes.append({'table':table,'path':str(doc),'text':text,'interpretation':'localofficialdocument is documentation;dates/deliveryschedule not measured historical per-row availabletime;samplequery code e.gsp500 action=split not treated valid enum evidence'})
 for field in header:
  lineno,raw=dictionary[(table,field)];semantic,dtype,meaning,group=SPECS[table][field]
  parse='保留原utf8；规范派生列不可覆盖原列；不统一strip/upper/lower/unicode折叠或数字化，大小写及内嵌/首尾空格原文保留，疑似空格污染另标警告。'
  missing=MISSING;flags=[];reuse=['existing all-string exact-row structural archive/audit; no new canonical cast applied']
  if group=='bool':parse='派生nullable bool只接受精确Y=>true、N=>false；未知非空token保留raw、typed null并标UNKNOWN_BOOL_TOKEN；不把空值或未知默认false，不自动大小写修复。'
  elif group in ['date','eventdate']:
   parse='派生date32只接受精确ASCII YYYY-MM-DD并真实历法校验；非法非空保留raw、typed null及INVALID_DATE；无秒/时区的日期不转午夜UTC可用时刻，不填缺日期。'
   flags += ['date_precision_only_not_publication_timestamp']
  elif group=='nativeid':
   parse='raw字段保持text；证券上下文可复用已验exact_native_integer生成独立精确正整数和SHARADAR:<id>视图；canonical ASCII[1-9][0-9]*，拒绝bool/小数/科学记数字符串/Unicode数字/float舍入；int64列写入前另核0<id<=9223372036854775807，越界仅隔离规范视图、不截断/溢出；不抹原值或跨实体表强制股票namespace。'
   reuse += [str(reusepaths['exact_id_guard'])+'::exact_native_integer (security contexts only)']
  elif group=='idlist':parse='原文保留；根据官方明确space-delimited另生成有序token list及raw-span；不改变ID大小写/前导零、不排序去重，不从list共现推同一证券；空串不是单个空ID。'
  elif group=='related':parse='保留raw关系串；本地文档未明确完整分隔/转义协议，不凭猜测拆分作为canonical join键；可保留既有已证alias边，但不能从relatedtickers自动同义替换。'
  elif group=='sic':parse='保留字符串，包括前导零；可选4位ASCII数字校验，不自动补零/截位/转整数；异常保留待判；历史有效期另靠已核事件重建且保留假设。'
  elif group=='currency':parse='原文保留；可另标候选ISO代码/未知码，但不自动upper，不由NA/空串推USD，不跨table继承币种或填历史FX。'
  elif group=='spaction':parse='精确current/added/removed/historical枚举；未知非空值保留raw并标UNKNOWN_RECORD_KIND，不套actions的split等枚举，不丢行。'
  elif group=='contra':
   parse='保留raw原文；仅此字段精确N/A可令typed value=null、missing_kind=NOT_APPLICABLE；NA仍可为有效代码而不视N/A；空串=EMPTY未知，与N/A不适用分开。'
  elif group=='url':parse='保留URL原串及路径/参数大小写；只做语法提示不访问网络/跟随重定向/提取凭据。secfilings可另建CIK文本候选而不覆盖原URL，候选不得自动等同证券。'
  if table=='tickers':
   reuse += [str(reusepaths['identity_source'])+'::build_source_map securities master (raw snapshot carry,not all normalized fields)']
   if field in ['table','ticker','permaticker']:reuse += [str(reusepaths['identity_summary'])+'::table-scoped keys',str(reusepaths['overlay_mapping'])+'::two bounded native aliases,not generic relatedticker merge']
   if field in ['exchange','category','isdelisted','siccode','firstpricedate','lastpricedate']:reuse += [str(reusepaths['qualification_receipt'])+'::conditional historical qualification/backcast only']
   if field in ['exchange','siccode','sector','industry','sicsector','sicindustry','famaindustry','category']:flags += ['snapshot_or_conditional_backcast_not_strict_historical_known_at']
   if field in ['scalemarketcap','scalerevenue']:flags += ['maximum_observed_bucket_future_information_risk']
   if field in ['permaticker','ticker','relatedtickers','cusips','figi','secfilings']:flags += ['native_class_vs_issuer_vs_alias_relation_must_not_collapse']
  if table=='sp500':flags += ['SP500_not_Nasdaq_universe','current_labels_not_historical_symbols','effective_date_not_announcement_known_at']
  contracts.append({'field_id':table+'.'+field,'source_table':table,'source_column':field,'original_physical_type':raw['parquet_type'],'actual_parquet_type':str(pf.schema_arrow.field(field).type),'actual_parquet_nullable':pf.schema_arrow.field(field).nullable,'normalized_semantic_type':semantic,'proposed_normalized_physical_type':dtype,'normalized_type_spec':{'kind':('nullable_boolean' if group=='bool' else 'nullable_date32' if group in ['date','eventdate'] else 'context_scoped_exact_int64_projection' if group=='nativeid' else 'ordered_utf8_identifier_list_projection' if group=='idlist' else 'utf8'),'nullable_projection':True,'source_raw_type':'utf8','date_timezone':None,'state_columns':['value_state','missing_kind','parse_error'],'raw_column_never_overwritten':True},'documentation_only_alias':({'isfilter':'isFilter','isprimarykey':'isPrimaryKey','unittype':'unitType'}.get(field) if table=='descriptions' else None),'meaning':meaning,'dictionary_description':raw['description'],'dictionary_unit_annotation':raw['unit'],'dictionary_evidence':{'path':str(DICT),'CSV_line':lineno},'official_local_doc':str(doc),'parse_or_projection_contract':parse,'missing_contract':missing,'raw_value_and_ordinal_retention':{'raw_value':'exact parsed source field retained as utf8,not replaced by norm projection;rawZIP immutable','source_input_kind':'frozen_input_parquet','parquet_physical_ordinal':'zero-based physical recordordinal in boundParquet,assigned beforefilters/sorts;stableonlywithin exactsourcefile/snapshot/table','rowgroup_offset_locator':'sourcefile SHA+snapshot+table+rowgroup_index+row_offset_in_rowgroup;equivalentstablelocator','raw_csv_logical_record_ordinal':None,'source_ordinal_namespace':'parquet_physical (never mislabeled raw_CSV)','source_row_ordinal_alias':'ifBusesgenericname,explicitnamespace mustidentify parquetphysical;CSVlogicalordinal remainsNULL','source_identity_key':'source_snapshot_id+table+frozen_parquet_sha256+parquet_physical_ordinal','present_in_existing_clean_parquet':False,'do_not_substitute':'Parquetphysicalrowindex isvalid frozen-input locator but not rawCSVlogicalposition: old SELECT DISTINCT has no ORDER BY;unknownCSVordinalstaysNULL','original_archive':'retainoriginal archivepath/hash and member forrawstring traceback;not requiredtorescanZIP torecoverCSVorder','implementation_owner':'B solecommonprotocol;physicalordinalview materializationnotperformedbyA','global_cleaning_block_due_to_unknown_CSV_order':False},'reuse_evidence':reuse,'scope_flags':flags,'current_delivery_status':'IMPLEMENTABLE_FIELD_CONTRACT_ONLY_NO_NEW_NORMALIZED_DATA','footer_not_null_does_not_prove_no_semantic_missing':True,'full_field_values_revalidated_this_task':False,'global_base_or_stage5_signoff':None})
 keys={'descriptions':['table','indicator'],'tickers':['table','permaticker','ticker'],'sp500':['date','action','ticker']}[table]
 tablecontracts.append({'table':table,'snapshot_candidate_key':keys,'cross_snapshot_key':['source_snapshot_id']+keys,'physical_row_key':['source_snapshot_id','table','frozen_parquet_sha256','parquet_physical_ordinal'],'equivalent_physical_locator':['frozen_parquet_sha256','rowgroup_index','row_offset_in_rowgroup'],'raw_csv_logical_record_ordinal':None,'unknown_CSV_order_blocks_global_cleaning':False,'candidate_key_is_not_dedup_instruction':True,'prior_audit':{'rows_before':audit['rows_before'],'rows_after':audit['rows_after'],'duplicates_removed':audit['exact_duplicate_rows_removed'],'conflicting_groups':audit['conflicting_key_groups_preserved'],'missing_keys':audit['missing_key_rows']},'current_footer_rows':meta.num_rows,'legitimate_repeats':{'descriptions':'sameindicatorindifferenttables/snapshots valid;samekeyconflictingdocrevision retained/versioned,not last-writewins','tickers':'samepermaticker/ticker acrossdifferenttable rows valid;differentclasses sameissuer/name/CIK valid;relatedidentifiers do notcollapse','sp500':'sameticker acrossdates/actions valid;quarterlyhistorical andcurrentsnapshot distinct;added/removed pairedrows distinct;alternativeclasses distinct'}[table],'same_candidate_key_conflict':'preserveallsourceordinals+payloads and flagCONFLICTING_CANDIDATE_KEY;not automatically choose last/first','exact_duplicate_policy':'retain frozenParquet input multiplicity+physicalordinal lineage;optionalcanonicaldedup keeps inputrowmembership sidecar;rawZIP preserved;do not claimunobservedrawCSVordering','date_action_contract':({'current':'date=source refresh,not constituent change','historical':'date=quarterend snapshot from1998-03-31;never apply this cutoff toalladded/removedevents','added_removed':'source effective date,not announcement;no open/close resolution;priorarchiveaudit min1957-03-04 notautoerror'} if table=='sp500' else None),'table_use_boundary':{'descriptions':'documentation rowunittypes/PKflags do not auto-cast303 fields or prove uniqueness;retain descriptions rows426 evenifbeyond14physicaltables','tickers':'partition bytable/entitykind,join stable native within reviewed context;currentmaster not completehistorical identity/vintage;firstprice!=IPO','sp500':'event/list/snapshot metadata forSP500 only;do not construct Nasdaquniverse or survivorship-free historical SP500 from currentonly'}[table]})
S('field_contracts.json',contracts);S('table_key_and_reuse_contracts.json',tablecontracts);S('actual_footer_and_archive_evidence.json',footers);S('official_local_doc_readback.json',docnotes)
with (O/'42字段合同.csv').open('w',newline='',encoding='utf-8-sig') as f:
 w=csv.writer(f);w.writerow(['field_id','source_type','normalized_semantic_type','proposed_physical_type','meaning','parse_contract','scope_flags','current_status'])
 for z in contracts:w.writerow([z['field_id'],z['actual_parquet_type'],z['normalized_semantic_type'],z['proposed_normalized_physical_type'],z['meaning'],z['parse_or_projection_contract'],'|'.join(z['scope_flags']),z['current_delivery_status']])
S('reuse_coverage.json',{'status':'PASS_42FIELD_CONTRACT_COVERAGE_ONLY_PARTIAL_EXISTING_PROCESSING','table_field_counts':dict(collections.Counter(z['source_table'] for z in contracts)),'field_count':len(contracts),'dictionary_total_fields':len(allfields),'raw_string_retention_existing':42,'new_typed_columns_materialized':0,'existing_stored_ordinal_columns':0,'accepted_source_locator':'boundfrozenParquetphysicalordinal orrowgroup/offset;rawCSVlogicalordinalNULL','unknown_CSV_order_is_not_global_block':True,'actual_footer_reads':3,'actual_archive_central_directory_and_header_reads':3,'new_full_table_row_scans':0,'old_rows_before_after':{t['table']:t['prior_audit'] for t in tablecontracts},'reuse_status':'reuse immutable source/clean snapshots and accepted exactID/conditionalqualification/boundedalias evidence;contract not assertion full42normalized values checked','B_interface':'B may consume field_contracts.json/table_key_and_reuse_contracts.json via singlecommonprotocol;no secondparserlibrary provided','stage5_overall_signed':False})
inputs += [DATA/'primary_keys.json'];S('input_manifest.json',[{'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()} for p in dict.fromkeys(inputs)])
print('contracts',len(contracts),'tablefields',dict(collections.Counter(z['source_table'] for z in contracts)),'source rows:',{x['table']:x['actual_footer']['rows'] for x in footers})
