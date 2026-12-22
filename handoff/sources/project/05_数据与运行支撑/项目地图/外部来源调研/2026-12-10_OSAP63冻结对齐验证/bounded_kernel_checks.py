"""Small deterministic comparisons using pinned pure kernels; no production runners."""
import csv
import hashlib
import importlib.util
import json
import pathlib
import sys

import pyarrow.parquet as pq

sys.dont_write_bytecode=True
OUT=pathlib.Path(__file__).resolve().parent
ROOT=OUT.parents[3]
BOARD=ROOT/'02_因子研究与量化选股'
STAGE=BOARD/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
SPECS=json.loads((STAGE/'D_月窗48共享上下文适配_v29/specs.json').read_text())['records']


def module(pin,name):
    path=pathlib.Path(pin['path']);body=path.read_bytes();assert hashlib.sha256(body).hexdigest()==pin['sha256']
    spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
    return m


def save(name,rows):
    with (OUT/name).open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)


def main():
    sample=list(csv.DictReader((OUT/'三股公开面板_2010_2025_只读摘录.csv').open(encoding='utf-8-sig')))
    published={(int(r['permno']),int(r['yyyymm'])):r for r in sample}
    old=BOARD/'核查/OSAP_High52_2026-11-30'
    pins=json.loads((old/'manifest.json').read_text())
    k=module(SPECS['OSAP:2026.10:High52']['kernel'],'frozen_high52_readonly_check')
    result=[]
    for ticker,pid in pins['sample'].items():
        file=old/f'{ticker}_daily.csv';assert hashlib.sha256(file.read_bytes()).hexdigest()==pins['sources'][file.name]['sha256']
        rows=list(csv.DictReader(file.open()))
        for month in pins['months']:
            target=str(month)[:4]+'-'+str(month)[4:];input_rows=[{'date':r['date'],'P':float(r['close'])} for r in rows if r['date'][:7]<=target]
            value=k.calculate(input_rows,target)['raw'];expected=float(published[pid,month]['High52'])
            result.append({'证券':ticker,'PERMNO':pid,'月份':month,'固定High52核_实际缓存输入':value,'OSAP现成值':expected,'绝对差':abs(value-expected),'既有专项诊断阈值1e_6内':abs(value-expected)<=1e-6,'范围':'纯冻结计算核+既有跨供应商真实输入；非Sharadar全市场冻结结果等价'})
    save('High52_固定核12组重验.csv',result)
    path=STAGE/'A_市场历史共享输入_v16/production/monthly/bucket_19.parquet'
    t=pq.ParquetFile(path).read().to_pylist();apple={r['month']:r for r in t if r['permaticker']==199059 and r['month']<='2020-12'}
    origin=min(apple);first=int(origin[:4])*12+int(origin[5:])-1;last=2020*12+11;seq=[]
    for mi in range(first,last+1):
        mo=f'{mi//12:04d}-{mi%12+1:02d}';prev=f'{(mi-1)//12:04d}-{(mi-1)%12+1:02d}';r=apple.get(mo);p=apple.get(prev)
        valid=bool(r and p and r['monthly_return_status']==0 and r['last_price_is_calendar_final_session'] and p['last_price_is_calendar_final_session'])
        seq.append({'ret':r['monthly_price_index_return_last_observed'] if valid else None,'operator_state':'VALID' if valid else 'STRUCTURAL_PROJECT_BOUNDARY' if mi==first else 'UNKNOWN_RETURN'})
    results=[]
    for sid,spec in SPECS.items():
        if not sid.startswith('OSAP:') or not spec['parameters'].get('lags') or sid.endswith(':STreversal'):continue
        kernel=module(spec['kernel'],'frozen_monthly_'+sid.split(':')[-1]);z=kernel.calculate(seq,spec['parameters']);name=sid.split(':')[-1]
        expected=published[14593,202012].get(name);expected=float(expected) if expected else None;value=z['raw']
        delta=abs(value-expected) if value is not None and expected is not None else None
        results.append({'定义ID':sid,'证券':'AAPL','月份':202012,'固定核与既有价格指数输入':value,'OSAP现成值':expected,'绝对差':delta,'本地状态':z['status'],'范围':'15个冻结纯核单点小样；沿用已缓存月回报并核相邻月均是历月末，不是生产重跑/全历史等价','所用冻结参数':json.dumps(spec['parameters'],ensure_ascii=False)})
    save('月收益15项_固定核单点对照.csv',results)
    daily=STAGE/'A_市场历史共享输入_v16/production/daily/bucket_19.parquet'
    subset=[]
    for batch in pq.ParquetFile(daily).iter_batches(columns=['permaticker','date','price_index_return','return_status'],batch_size=65536,use_threads=False):
        subset.extend(r for r in batch.to_pylist() if r['permaticker']==199059 and str(r['date']).startswith('2020-12'))
    assert len(subset)==22 and all(r['return_status']==0 for r in subset)
    moment=STAGE/'A_市场66与月窗组件_v8/OSAP_daily_max_skew_components_v1/moments.py'
    source_spec=importlib.util.spec_from_file_location('frozen_daily_moments',moment);mom=importlib.util.module_from_spec(source_spec);source_spec.loader.exec_module(mom)
    maximum,skew,status=mom.calculate([r['price_index_return'] for r in subset],len(subset));daily_results=[]
    for name,value in [('MaxRet',maximum),('ReturnSkew',skew)]:
        expected=float(published[14593,202012][name]);daily_results.append({'定义ID':'OSAP:2026.10:'+name,'证券':'AAPL','月份':202012,'固定核与既有日价格指数输入':value,'OSAP现成值':expected,'绝对差':abs(value-expected),'本地状态':status,'有效日数':len(subset),'范围':'固定纯核+现有共享缓存单月诊断；不是生产重跑'})
    save('日收益2项_固定核单点对照.csv',daily_results)
    (OUT/'固定核重验回执.json').write_text(json.dumps({'high52_groups':len(result),'high52_diagnostic_within_prior_1e_6':sum(r['既有专项诊断阈值1e_6内'] for r in result),'high52_max_abs_diff':max(r['绝对差'] for r in result),'monthly_definitions':len(results),'monthly_finite_pairs':sum(r['绝对差'] is not None for r in results),'monthly_source':str(path.resolve()),'monthly_source_sha256':hashlib.sha256(path.read_bytes()).hexdigest(),'monthly_origin':origin,'interpretation':'未为527项创建或放宽统一容差；精确差异保留。没有调用生产计算、更新正式计数或写原数据。'},ensure_ascii=False,indent=2))
    print('High52',len(result),'monthly',len(results),flush=True)


if __name__=='__main__':main()
