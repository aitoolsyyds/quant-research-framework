import pathlib,json,csv,hashlib,math,importlib.util,sys
from fractions import Fraction
import pyarrow.parquet as pq
import pyarrow.compute as pc
sys.dont_write_bytecode=True
P=pathlib.Path(__file__).resolve().parent;ROOT=P.parents[3];B=ROOT/'02_因子研究与量化选股';S=B/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';prev=P.parent/'2026-12-10_OSAP63冻结对齐验证'
cat=json.loads((S/'D_REAL统一计算入口_v46/catalog.json').read_text())['records'];pub={(int(r['permno']),int(r['yyyymm'])):r for r in csv.DictReader((prev/'三股公开面板_2010_2025_只读摘录.csv').open(encoding='utf-8-sig'))};receipts={}
def write(n,rows):
 with (P/n).open('w',encoding='utf-8-sig',newline='') as f:
  w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
def readhash(p):
 data=p.read_bytes();receipts[str(p.resolve())]=hashlib.sha256(data).hexdigest();return data
old=B/'核查/OSAP_High52_2026-11-30';pins=json.loads(readhash(old/'manifest.json'));spec=json.loads((S/'D_月窗48共享上下文适配_v29/specs.json').read_text())['records']['OSAP:2026.10:High52']['kernel'];k=pathlib.Path(spec['path']);assert hashlib.sha256(readhash(k)).hexdigest()==spec['sha256'];sp=importlib.util.spec_from_file_location('frozen_high52_bounded',k);mod=importlib.util.module_from_spec(sp);sp.loader.exec_module(mod);out=[]
for ticker,pid in pins['sample'].items():
 path=old/(ticker+'_daily.csv');assert hashlib.sha256(readhash(path)).hexdigest()==pins['sources'][path.name]['sha256'];rows=list(csv.DictReader(path.open()))
 for month in range(202001,202013):
  key=f'{month//100:04d}-{month%100:02d}';z=mod.calculate([{'date':r['date'],'P':float(r['close'])} for r in rows if r['date'][:7]<=key],key);ex=float(pub[pid,month]['High52']);delta=abs(z['raw']-ex)
  out.append({'股票':ticker,'PERMNO':pid,'月份':month,'冻结核_旧真实缓存':z['raw'],'OSAP公开值':ex,'绝对差':delta,'沿用原High52诊断1e_6':delta<=1e-6,'范围':'跨供应商价格输入对照；不等于全市场Sharadar冻结结果已验'})
write('High52_三股2020全年36组对照.csv',out)
f=[]
for month in ['201802','201803']:
 path=ROOT/f'05_数据与运行支撑/项目地图/V1.2并行分派/fiscal/wave12/run-001/output/period={month}/bucket=19/facts.parquet';readhash(path);t=pq.ParquetFile(path).read();t=t.filter(pc.equal(t['security_id'],'SHARADAR:199059'))
 for r in t.to_pylist():
  sid=r['source_id'];name=sid.split(':')[-1]
  if not sid.startswith('OSAP:') or name not in pub[14593,int(month)]:continue
  a=float(Fraction(int(r['raw_numerator']),int(r['raw_denominator']))) if r['raw_numerator'] is not None else None;b=pub[14593,int(month)][name];b=float(b) if b else None;delta=abs(a-b) if a is not None and b is not None else None
  f.append({'定义ID':sid,'股票':'AAPL','月份':month,'原有已存结果':a,'OSAP公开值':b,'绝对差':delta,'原结果状态':r['state'],'冻结版本一致':r['project_version']==cat[sid]['effective_project_version'],'原结果文件':str(path.resolve()),'判断':'有限值完全一致' if delta==0 else '有限值有差异' if delta is not None else '缺值对照_不计数值通过','身份范围':'使用202012单点既有AAPL映射199059与14593作2018研究小样；2018有效期证券桥仍未独立验收'})
write('OSAP财务36项_两个月已有结果扩样.csv',f)
# API返回指标与同供应商OHLCV复算，并对旧Yahoo拆股价格缓存对照。只做SMA30的简单算术诊断。
d=json.loads((P/'Twelve历史与证券请求实测.json').read_text());d={r['name']:r for r in d};ts=sorted(d['time_series_aapl_2020']['response']['values'],key=lambda r:r['datetime']);api={r['datetime']:float(r['sma']) for r in d['sma_aapl_202012']['response']['values']};cache=list(csv.DictReader((old/'AAPL_daily.csv').open()));a=[]
for i,r in enumerate(ts):
 day=r['datetime']
 if day not in api:continue
 same=sum(float(x['close']) for x in ts[i-29:i+1])/30 if i>=29 else None
 local=[x for x in cache if x['date']<=day][-30:];val=sum(float(x['close']) for x in local)/30
 a.append({'日期':day,'API_SMA30':api[day],'同供应商OHLCV均值30':same,'同供应商差值':abs(same-api[day]) if same is not None else None,'旧Yahoo拆股价格均值30':val,'跨供应商差值':abs(val-api[day]),'说明':'SMA30算术诊断；不是Sharadar正式冻结入账'})
write('Twelve_SMA30_21日数值对照.csv',a)
expected={r['date'] for r in cache if r['date'].startswith('2020-12')};actual=set(api);summary={'high52_groups':len(out),'high52_within_existing_diagnostic':sum(x['沿用原High52诊断1e_6'] for x in out),'high52_max_difference':max(x['绝对差'] for x in out),'financial_pairs':len(f),'financial_versions_match':sum(x['冻结版本一致'] for x in f),'financial_both_finite':sum(x['绝对差'] is not None for x in f),'financial_exact':sum(x['绝对差']==0 for x in f),'financial_difference':sum(x['绝对差'] is not None and x['绝对差']!=0 for x in f),'financial_null':sum(x['绝对差'] is None for x in f),'sma_pairs':len(a),'sma_same_vendor_max_difference':max(x['同供应商差值'] for x in a if x['同供应商差值'] is not None),'sma_cross_vendor_max_difference':max(x['跨供应商差值'] for x in a),'api_missing_vs_cache':sorted(expected-actual),'api_extra_vs_cache':sorted(actual-expected),'full_history_recalculation':False,'production_write':False}
(P/'进一步确认统计.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2));(P/'只读输入SHA256.json').write_text(json.dumps(receipts,ensure_ascii=False,indent=2));print(json.dumps(summary,ensure_ascii=False,indent=2))
