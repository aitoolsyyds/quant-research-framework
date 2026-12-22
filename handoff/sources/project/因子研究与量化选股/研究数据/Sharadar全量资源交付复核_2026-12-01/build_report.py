import json
from pathlib import Path
OUT=Path(__file__).resolve().parent
j=json.loads((OUT/'resource_review_manifest_v1.json').read_text())
gaps=[
('insiders.issuername','官方已说明不填充的保留字段','field_dictionary的issuername说明当前数据文件不填充；原CSV与Parquet均无该列，非本次转换遗漏。无需补下载。'),
('actiontypes/eventcodes/TABLE-DESCRIPTIONS','descriptions内嵌字典，非漏下3表','426字典行包括14表描述、71动作类型和37事件码；本数据实际观察64动作类型，不要求字典类型全有事件。'),
('CVR或有价值权利','官方FAQ明确不包含','并购现金/换股、可选择对价和估计对价存在，不证明逐案权利完整。未核的CVR不填0；不重下同包寻求补齐。'),
('PERMNO桥与历史资格','项目适配待验，非资源漏下载','permaticker是Sharadar证券类股ID，不是PERMNO。当前exchange/relatedtickers/价格极值不能直接还原历史Nasdaq普通股池。'),
('财报与持仓时点','项目适配待验','AR是申报日粒度，非盘中精确可用时刻；MR与lastupdated不能回填历史。持仓期末不等于公开申报日，修订版本另验。'),
('行情调整与退出标签','项目适配待验','stocks的OHLCV为拆股调整，closeunadj与closeadj分别列示；不是整套原始OHLCV自动齐。closeadj不证明所有退出现金/换股/权利均已处理。'),
('时间覆盖','供应商此快照边界','stocks从1997-12-31、holdings从2013-06-30。Full History不等于每证券全寿命无缺口，也不涵盖OSAP自1926全部历史。'),
('预期/期权/分钟逐笔/借券等','不在当前14表资源及字段目录','不含IBES式分析师历史预测、OptionMetrics报价、TAQ逐笔、借券费或完整CRSP/Compustat原库。不声称供应商另有未购层级；无需因此重下14表。'),
('Drive回执','保存的云端元数据证据，非本次实时云端或字节复验','两包旧回执与中控记录一致；cloud_sha256_verified=false。本次未查询Drive或回下大包。无需重传。'),
('最终交接sidecar','后生成记录在冻结ZIP之外','FROZEN里的上传待完成早于成功回执。最终Drive和中控回执本地保留，未收入较早冻结包；数据资源与官方说明仍在包中。本次不重打包/上传。'),
('个人许可及保存期限','来源许可边界','保存terms为个人非职业许可，限制转授/可重建数据再分发；终止后30日删除相关副本，合规不可重建衍生结果可保留。不推断未提供的额外商业合同。')]
gap_records=[{'item':x,'classification':y,'finding_and_action':z} for x,y,z in gaps]
(OUT/'缺口与边界.json').write_text(json.dumps(gap_records,ensure_ascii=False,indent=2)+'\n')
lines=['# Sharadar Full History全资源完整性与归档复核','',
'结论：已购官方目录的14表资源齐，原件到Parquet及两个归档包的结构对应通过本轮复核。未发现需补下载的资源文件。insiders.issuername是唯一字段集合差异，官方已说明当前不填充，原件与派生均未提供。此结果不代表历史Nasdaq普通股数据层或策略研究通过。','',
'## 本次实际核查','',
'- 保存的官方subscribe页面Full History Bundle逐名14表，与descriptions中的14个TABLE-DESCRIPTIONS及下载成功记录一致。入门页13表旧概览不替代逐名清单。',
'- 只读14原ZIP的中央目录和CSV表头，以及14个Parquet footer的行数、字段顺序、类型；未全量重扫数值。303个实际字段均为string，类型转换仍须按字段单位显式适配。',
'- 82个冻结文件当前存在且大小一致；本次重核38个小型说明、代码与清单哈希，21份官方文档哈希一致。冻结清单自身哈希与中控旧验收引用吻合。',
'- 大文件SHA256引用原中控82文件逐字节验收，不冒称本次重算。两个包中央目录47/61项与包清单匹配，未重跑全包CRC。原CRC/CSV严格解析、14表共28条全字段样本回读引用既有证据。',
'- Drive仅复核保存的上传及中控独立元数据回执，没有实时连接或重下载。没有浏览器、凭据读取、上传、采购、因子或回测执行。','',
'## 完整性矩阵','',
'日期复用既有全量解析极值，不证明每证券与中间各日连续。metadata端点也不是历史证券资格区间。','',
'| 表 | 行数 | 实际列 | 日期覆盖 | 资源及用途 |','| --- | ---: | ---: | --- | --- |']
for r in j['table_records']:
 d=r['date_ranges_prior_full_scan']
 if 'date' in d:dt='—'.join(d['date'])
 elif 'firstpricedate' in d:dt='元数据端点 '+d['firstpricedate'][0]+'—'+d['lastpricedate'][1]
 else:dt='元数据，无收益期'
 lines.append('| '+r['table']+' | '+f"{r['rows_from_footer_now']:,}"+' | '+str(r['fields_count'])+' | '+dt+' | 齐；'+r['purpose']+('；issuername官方不填充' if r['table']=='insiders' else '')+' |')
lines+=['',
'总计204,844,137行；原ZIP 3,642,546,416字节，内部CSV 13,784,676,905字节，Parquet 4,394,203,930字节。既有审计记录精确整行重复移除0、主键空值及冲突0；财报原报/重述维度分开保留。这些历史检查不扩成当前全量再验。','',
'复用现有证券覆盖汇总：tickers中stocks元数据21,052条，存续标记6,303条、退出14,749条；当前NASDAQ标记13,089条，包含不同证券类型及已退出记录。均不是当前可交易普通股数或历史合格池；未新扫各表独立证券数。','',
'ARQ/ART/ARY/MRQ/MRT/MRY六维度均存在。calendardate最大2026-12-31是标准报告期标签，不是拥有未来财报/收益。各表date最新不同，分别记录，不统称已更新至当前交易日。','',
'## 两个完整包与Drive回执','',
'| 归档包 | 字节数 | 历史已验SHA256 | 保存Drive回执对应对象 |','| --- | ---: | --- | --- |']
for pk,cl in zip(j['package_checks'],j['cloud_archive_evidence']):
 lines.append('| '+pk['name']+' | '+f"{pk['actual_bytes']:,}"+' | '+pk['historical_sha256']+' | [文件]('+cl['url']+') |')
lines+=['',
'保存回执的文件名、大小、父目录及shared=false与中控独立验收一致，引用本地包SHA也一致。没有云端回下哈希；本次未实时查询，所以仅判保存的云端元数据证据一致，不声称当前在线性与逐字节云端复验。','',
'FROZEN_DELIVERY及controller_acceptance中BROWSER_UPLOAD_PENDING属于早期状态；后续full_archives_verified、delivery_status和controller_final_handoff已有完成证据。保持冻结文件不动，以后生成sidecar解释时序。最终回执在两个较早打包ZIP之外，本地存在，本次不改包或上传。','',
'## 缺口分类与处理','']
for a,b,c in gaps:lines.append('- '+a+'：'+b+'。'+c)
lines+=['',
'## 许可、来源和复现','',
'依据为快照目录内21份官方说明、field_dictionary、各manifest与独立回读。官方完整表清单见保存subscribe.html，字段/调整与时点见各表说明，CVR边界见FAQ，许可见terms。没有实时计费账户查询；已购Full History依据既有明确交接及14张full导出成功记录。','',
'个人私有Drive不使许可变成永久买断，也不自动授权给队友/机构共享原表或可重建数据。记录保存条款，不改变任何权限或判定未提供额外合同。','',
'交付文件：完整性矩阵.csv、字段与类型.csv、resource_review_manifest_v1.json、check_result.json、缺口与边界.json、结论.json。manifest包含绝对路径、大小、来源哈希、当前核查和历史复用的区分。','',
'在项目根用现有环境运行下面两条命令，只写本审查目录：','',
'~~~sh',
".venv-qlib/bin/python '因子研究与量化选股/研究数据/Sharadar全量资源交付复核_2026-12-01/review_resources.py'",
".venv-qlib/bin/python '因子研究与量化选股/研究数据/Sharadar全量资源交付复核_2026-12-01/build_report.py'",
'~~~','',
'原冻结目录、OSAP、Notion和Drive均未修改。旧实验Goal未恢复，本次也未替原数据作者执行股票池、标签、因子或策略业务验收。']
(OUT/'完整性与归档复核.md').write_text('\n'.join(lines)+'\n')
summary={'archive_resource_decision':'PASS_WITH_DOCUMENTED_UNPOPULATED_FIELD_EXCEPTION','tables_present':14,'tables_expected':14,'missing_download_resources':[],'documented_field_exception':'insiders.issuername not populated per official description; no redownload required','historical_nasdaq_acceptance':'NOT_ASSESSED_IN_THIS_RESOURCE_AUDIT','cloud_decision':'SAVED_METADATA_RECEIPTS_MATCH_ONLY_NOT_LIVE_REQUERY_OR_BYTE_HASH','large_hashes':'REUSED_PRIOR_CONTROLLER_ATTESTATION','source_snapshot_readonly':True}
(OUT/'结论.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(summary,ensure_ascii=False))
