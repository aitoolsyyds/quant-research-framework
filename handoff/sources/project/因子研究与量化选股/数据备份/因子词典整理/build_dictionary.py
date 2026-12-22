from pathlib import Path
import json,re,pandas as pd,pyarrow.parquet as pq
HERE=Path(__file__).resolve().parent
P=HERE.parent/'OSAP_2026.10'
doc=pd.read_csv(P/'公开数据/SignalDoc.csv').astype(object).where(lambda x:x.notna(),None)
rows=sum([json.loads((HERE/f'释义_{n}.json').read_text()) for n in [1,2,3]],[])
assert len(rows)==331 and len({r['id'] for r in rows})==331
assert {r['id'] for r in rows}==set(doc.Acronym)
by={r['id']:r for r in rows}
fix={
'cfp':{'data':'经营现金流oancf÷公司市值；现金流缺失时，用净利ib减去按流动资产、现金、流动负债、短债、应付税及折旧构造的应计额估算。'},
'MS':{'data':'低账面市值比股票中，按同行比较盈利、现金流、盈利及销售稳定性、研发、资本开支与广告投入，累计8项得分。','meaning':'原始0—8项达标数，发布时≤1并为1、≥6并为6；高值表示满足更多成长质量条件。'},
'retConglomerate':{'data':'用各业务分部销售额作权重，加权对应2位SIC行业中单一业务公司的月收益。','meaning':'值越高，集团各业务所对应行业的当月表现越好；不是该集团自身实际股票收益。'},
'RIO_Turnover':{'data':'机构持股比例经市值校正后滞后6个月分五组；仅对成交量÷股数位于当月最高五分位的股票，保留其机构持股分组。','meaning':'1—5表示残差机构持股从低到高；只覆盖高换手组，其他股票为空值。'},
'AnalystValue':{'purpose':'用分析师盈利预测估算公司价值，衡量相对市值的贵便宜。','data':'分析师盈利预测、账面权益、分红及市值；按12%折现率，将账面权益加未来剩余收益现值，再除市值。','meaning':'值越高，模型估值相对市值越高；不是预测上涨概率。'},
'IntrinsicValue':{'data':'历史ROE、账面权益、分红及市值；按12%折现率，用账面权益加未来剩余收益现值估值，再除市值。','meaning':'高值表示基于历史盈利估出的价值相对市值较高。'},
'DownRecomm':{'name':'分析师评级下调','purpose':'识别分析师对股票投资评级转差。','data':'取各分析师月末IBES评级ireccd的均值；高于上一次有效观测的评级均值时记1，否则0。','meaning':'1=平均评级数值上升，即评级转差；0=未满足该条件。不是EPS预测下调。'},
'UpRecomm':{'name':'分析师评级上调','purpose':'识别分析师对股票投资评级转好。','data':'取各分析师月末IBES评级ireccd的均值；低于上一次有效观测的评级均值时记1，否则0。','meaning':'1=平均评级数值下降，即评级转好；0=未满足该条件。不是EPS预测上调。'},
}
fix.update(json.loads((HERE/"补充释义.json").read_text()))
fix.update(json.loads((HERE/"核对修正.json").read_text()))
fix.update(json.loads((HERE/"核对修正补充.json").read_text()))
for k,v in fix.items():by[k].update(v)
# Exact published signal coverage, distinct from original-paper sample dates.
coverage={}
for name,start,end in re.findall(r'│\s*(\w+)\s*┆\s*(\d{6})\s*┆\s*(\d{6})\s*┆', (P/'公开数据/storage_checks.txt').read_text()):coverage[name]=(start,end)
fields={}
for filename,kind in [('Predictors.parquet','候选因子'),('Placebos.parquet','对照信号')]:
 for name in pq.read_metadata(P/'公开数据/Firm Level Characteristics'/filename).schema.names:
  if name not in ['permno','yyyymm']:fields[name]=kind
assert len(fields)==322
assert set(fields)<=set(coverage),set(fields)-set(coverage)
root=next((P/'公式源码/解压源码').iterdir())
source_files=list((root/'Signals/pyCode').rglob('*.py'))
all_code={f:f.read_text() for f in source_files}
def source(name):
 exact=[f for f in source_files if f.stem==name]
 if exact:return str(exact[0].relative_to(root))
 combined=[f for f in source_files if re.search(r'(^|_)'+re.escape(name)+r'(_|$)',f.stem)]
 if combined:return str(combined[0].relative_to(root))
 candidates=[f for f in source_files if (re.search(r'[\"\']'+re.escape(name)+r'[\"\']',all_code[f]) and ('Predictors' in str(f) or 'Placebos' in str(f)))]
 return str(candidates[0].relative_to(root)) if candidates else ''
records=[]
for item in doc.to_dict('records'):
 r=dict(by[item['Acronym']]);sign=item['Sign'];category=item['Cat.Signal']
 r['category']=category;r['direction']='高值优先' if sign and sign>0 else '低值优先' if sign and sign<0 else '未指定'
 r['availability']='公开值' if r['id'] in fields else '已移除' if category=='Drop' else '逐股值未公开'
 dates=coverage.get(r['id']);r['coverage']=dates[0][:4]+'-'+dates[0][4:]+'—'+dates[1][:4]+'-'+dates[1][4:] if dates else '无公开逐股值'
 r['source_file']=source(r['id'])
 for key in ['data','meaning','purpose']:
  r[key]=re.sub(r'^(源码|定义|源码为准|定义与源码)[:：]','',r[key])
  r[key]=re.sub(r'\|([^|]+)\|',r'abs(\1)',r[key]).replace('|','／').replace('\n',' ')
 records.append(r)
bad=[r for r in records if any(w in str(r) for w in ['截断','未核','存疑','TODO','需按源码','无法确认','无源码','疑难:'])]
assert not bad,bad
(HERE/'完整因子词典.json').write_text(json.dumps(records,ensure_ascii=False,indent=2))
pd.DataFrame(records).to_csv(HERE/'完整因子词典.csv',index=False)
intro='[数据下载](https://example.invalid/private-resource) · [原始定义](https://huggingface.co/datasets/OpenSourceAP/CrossSection/blob/Data-Release-2026.10/SignalDoc.csv)\n\n方向沿用作者原始因子值的设定，不是未来收益保证。覆盖期指公开因子值的月份；2025年之后的延用值不代表未来已实现收益。字段带_q代表财报口径，不改变本数据按月提供。\n'
chunks=[intro]
for category,title in [('Predictor','候选因子（212项；209项有公开逐股值）'),('Placebo','对照信号（114项；113项有公开逐股值）'),('Drop','作者已移除（5项）')]:
 selected=[r for r in records if r['category']==category]
 for pos in range(0,len(selected),45):
  lines=['## '+title+(' · 续' if pos else ''),'','| 指标／字段 | 用意 | 输入数据与计算 | 数值代表什么 | 作者方向 | 公开值覆盖期 |','| --- | --- | --- | --- | --- | --- |']
  for r in selected[pos:pos+45]:
   link='https://github.com/OpenSourceAP/CrossSection/blob/v2.1.0/'+r['source_file'] if r['source_file'] else 'https://huggingface.co/datasets/OpenSourceAP/CrossSection/blob/Data-Release-2026.10/SignalDoc.csv'
   name=r['name']+' · ['+r['id']+']('+link+')'
   if r['availability']!='公开值':name+='（'+r['availability']+'）'
   lines.append('| '+' | '.join([name,r['purpose'],r['data'],r['meaning'],r['direction'],r['coverage']])+' |')
  chunks.append('\n'.join(lines))
(HERE/'Notion内容分块.json').write_text(json.dumps(chunks,ensure_ascii=False,indent=2))
(HERE/'因子词典.md').write_text('\n\n'.join(chunks)+'\n')
print('records',len(records),'published',len(fields),'coverage',len(coverage),'chunks',len(chunks),'chars',sum(map(len,chunks)))
print('sources',sum(bool(r['source_file']) for r in records));print('unpublished',[r['id'] for r in records if r['availability']=='逐股值未公开'])
