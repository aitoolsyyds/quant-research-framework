"""Primary-document metadata only;does not load financial data or run signals."""
from pathlib import Path
from collections import Counter
import re,json,hashlib
ROOT=Path(__file__).resolve().parent
SRC=ROOT/'sources'
DOCS={
 'q5_2018June':('nber_q5_w24709','https://www.nber.org/system/files/working_papers/w24709/w24709.pdf','NBER24709;June2018'),
 'which_2018July':('nber_which_factors_w20682','https://www.nber.org/system/files/working_papers/w20682/w20682.pdf','NBER20682;revisedJuly2018'),
 'replication_2017May':('nber_replicating_w23394','https://www.nber.org/system/files/working_papers/w23394/w23394.pdf','NBER23394;May2017')}
def locator(key,needle,section):
 stem,url,version=DOCS[key];text=(SRC/(stem+'.txt')).read_text();m=re.search(re.escape(needle).replace(r'\ ',r'\s+'),text,re.I);assert m,(key,needle);page=text[:m.start()].count('\f')+1
 return dict(document_version=version,official_url=url+'#page='+str(page),pdf_page=page,section=section,anchor=needle,source_pdf=str((SRC/(stem+'.pdf')).resolve()),source_pdf_sha256=hashlib.sha256((SRC/(stem+'.pdf')).read_bytes()).hexdigest(),read_scope='定义相关段落已实际读取；不是当前global-q技术说明版本')

def main():
 text=(SRC/'nber_replicating_w23394.txt').read_text();ms=[m for m in re.finditer(r'(?m)^\s*(A\.(\d+)\.(\d+))\s+([^\n]+)',text) if not m[4].startswith('for ')];assert len(ms)==len({m[1] for m in ms})==186
 headings=[]
 for m in ms:
  page=text[:m.start(1)].count('\f')+1;headings.append(dict(appendix_section=m[1],source_group=int(m[2]),heading_first_line=m[4],pdf_page=page,url=DOCS['replication_2017May'][1]+'#page='+str(page),scope='HISTORICAL2017_APPENDIX_SECTION_NOT_INDEPENDENT_CURRENT_FACTOR',note='一个小节可能含1/6/12月等多个变体；186小节不是447变量逐一ID，也不是2022年的188公开组合'))
 (ROOT/'legacy2017_appendix186_directory.json').write_text(json.dumps(headings,ensure_ascii=False,indent=2)+'\n')
 inventory=dict(review_date_local='2026-12-01 Australia/Melbourne',current_globalq_catalog={'status':'STILL_UNVERIFIED_OFFICIAL_PATHS_HTTP400','request_evidence':'retrieval_manifest.jsonl','bounded_paths':['https://www.global-q.org/testingportfolios.html','https://www.global-q.org/factors.html','https://theinvestmentcapm.com/research.html','https://theinvestmentcapm.com/'],'not_global_unavailability_claim':True},official_index_only={'home':'https://global-q.org/','search_index_observed_notice':'2025-05-03 testing portfolios updated through2024-12;2025-02-16 factor update through2024-12','factor_technical_document':'https://global-q.org/uploads/1/2/2/6/122679606/factorstd_2025feb.pdf','testing_technical_document':'https://global-q.org/uploads/1/2/2/6/122679606/portfoliostd_2025may.pdf','status':'官方网页/技术文档的搜索索引线索；本轮未实取全文，不称当前目录或最新2026版本'},versions=[dict(version='NBER23394 May2017',actually_obtained=True,anomaly_variable_count=447,category_counts={'momentum':57,'value_growth':68,'investment':38,'profitability':79,'intangibles':103,'trading_frictions':102},appendix_sections=186,appendix_section_counts=dict(Counter(m[2] for m in ms)),sample='1967-01..2014-12',source=locator('replication_2017May','We replicate the anomalies literature using a common set of procedures','Section3'),object_warning='含不同持有期变体的异常变量和测试组合；不能称447独立有效信号'),dict(version='HXZ2020发表版',anomaly_variable_count=452,status='前包2022官方索引所引历史数量；本轮未取得2020最终版全文，不拿2017PDF冒充'),dict(version='global-q July2022 technical document',testing_portfolios=188,status='前包官方索引范围，不是当前2025/2026目录实取数',category_counts={'momentum':41,'value_growth':32,'investment':29,'profitability':46,'intangibles':30,'frictions':10}),dict(version='NBER20682 revisedJuly2018',actually_obtained=True,scope='q四因子18组合与q5预期增长方法'),dict(version='NBER24709 June2018',actually_obtained=True,scope='预期未来投资率变化的1/2/3年预测及EG2×3组合')],license='3份NBER工作论文封面均保留作者版权，非市场数据/代码开放许可；本批用自己的中文解释和数学事实，不整段转载正文。现global-q数据再分发许可仍未知。',market_data_downloaded=False,experiments_run=False,no_further_retry_plan='停止该轮相同站点重试；当前目录需要官方站恢复/作者可读技术说明或可信官方存档，不从第三方补造')
 assert sum(inventory['versions'][0]['category_counts'].values())==447
 (ROOT/'source_inventory_and_version_boundaries.json').write_text(json.dumps(inventory,ensure_ascii=False,indent=2)+'\n')
 print(dict(legacy_sections=len(headings),historical_variables=447,current_catalog_verified=False))
if __name__=='__main__':main()
