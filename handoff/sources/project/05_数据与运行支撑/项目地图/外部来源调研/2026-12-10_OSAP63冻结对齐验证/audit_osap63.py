"""Read-only audit of existing OSAP panels, frozen source contracts and saved outputs.

Run with project .venv-qlib/bin/python. Writes only this investigation directory.
Does not import execution pipelines or recalculate historical factors.
"""
import collections
import csv
import hashlib
import json
import math
import pathlib
from fractions import Fraction

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

OUT = pathlib.Path(__file__).resolve().parent
ROOT = OUT.parents[3]
BOARD = ROOT / '02_因子研究与量化选股'
STAGE = BOARD / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
DATA = BOARD / '数据备份/OSAP_2026.10'
CODE = next((DATA/'公式源码/解压源码').glob('CrossSection-*')) / 'Signals/pyCode'
PANEL = DATA/'公开数据/Firm Level Characteristics'
PAST = OUT.parent/'2026-12-10_冻结527免费与付费全量核查'
READS = {}
pa.set_cpu_count(2)
pa.set_io_thread_count(2)


def sha(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda:f.read(4*1024*1024),b''): h.update(block)
    return h.hexdigest()


def load(path):
    path=pathlib.Path(path); b=path.read_bytes()
    READS[str(path.resolve())]={'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
    return json.loads(b)


def save(name, obj):
    (OUT/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False),encoding='utf-8')


def csvsave(name, rows):
    with (OUT/name).open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)


def scan_panels(names):
    stats, selected, receipts = {}, {}, {}
    old=load(PAST/'OSAP_公开文件实读证据.json')
    sums={line.split('  ',1)[1]:line.split('  ',1)[0] for line in (DATA/'SHA256SUMS.txt').read_text().splitlines() if '  ' in line}
    for tab in ['Predictors','Placebos']:
        path=PANEL/(tab+'.parquet');before=path.stat();pf=pq.ParquetFile(path)
        columns=[n for n in names if n in pf.schema_arrow.names]
        assert pf.schema_arrow.names==old[tab]['columns']
        keys=[];rows=0
        for n in columns:stats[n]={'file':tab,'finite':0,'nonfinite':0,'months':collections.Counter(),'examples':[]}
        for batch in pf.iter_batches(columns=['permno','yyyymm']+columns,batch_size=65536,use_threads=False):
            table=pa.Table.from_batches([batch]);m=table['yyyymm'].to_numpy();mask=(m>=201001)&(m<=202512)
            if not mask.any(): continue
            table=table.filter(pa.array(mask));m=table['yyyymm'].to_numpy();pid=table['permno'].to_numpy();rows+=len(m)
            keys.append(pid.astype(np.int64)*1000000+m)
            chosen=np.isin(pid,[14593,10107,12490])
            for n in columns:
                v=table[n].to_numpy(zero_copy_only=False);good=np.isfinite(v);s=stats[n];s['finite']+=int(good.sum());s['nonfinite']+=int((~good).sum())
                months,counts=np.unique(m[good],return_counts=True);s['months'].update({int(k):int(v) for k,v in zip(months,counts)})
                if len(s['examples'])<3:
                    for i in np.flatnonzero(good)[:3-len(s['examples'])]:s['examples'].append({'permno':int(pid[i]),'yyyymm':int(m[i]),'value':float(v[i])})
                for i in np.flatnonzero(chosen):
                    key=(int(pid[i]),int(m[i]));selected.setdefault(key,{'permno':key[0],'yyyymm':key[1]})[n]=float(v[i]) if good[i] else None
            print(tab,'scanned',rows,flush=True)
        allkeys=np.concatenate(keys);unique=np.unique(allkeys);assert len(unique)==len(allkeys),'duplicate panel keys'
        digest=sha(path);expected=sums[str(path.relative_to(DATA))];assert digest==expected,'backup hash drift'
        after=path.stat();assert (before.st_size,before.st_mtime_ns)==(after.st_size,after.st_mtime_ns),'input changed during read'
        receipts[tab]={'path':str(path.resolve()),'sha256':digest,'matches_saved_backup_sha':True,'matches_current_public_schema':True,'rows_2010_2025':rows,'unique_keys':len(unique),'duplicate_keys':len(allkeys)-len(unique),'target_columns':columns,'full_file_bytes':before.st_size}
        del allkeys,unique,keys
    for n,s in stats.items():
        s['first_month']=min(s['months']) if s['months'] else None;s['last_month']=max(s['months']) if s['months'] else None
        s['months_with_finite']=len(s['months']);s['finite_202512']=s['months'].get(202512,0)
        assert s['finite']>0,'target has no numeric values in requested historical window'
    save('逐列覆盖与公开样本.json',stats);save('公开面板完整性.json',receipts)
    csvsave('三股公开面板_2010_2025_只读摘录.csv',[selected[k] for k in sorted(selected)])
    return stats,selected


def frozen_outputs():
    rows=[]
    def add(path, forced=None):
        if not path.exists():return
        if path.suffix=='.parquet':
            data=pq.ParquetFile(path).read().to_pylist();READS[str(path.resolve())]={'bytes':path.stat().st_size,'sha256':sha(path)}
        else:data=load(path)
        if isinstance(data,dict):data=data.get('rows',data.get('features',[]))
        for r in data:
            if not isinstance(r,dict):continue
            sid=r.get('source_id',forced)
            if sid and sid.startswith('OSAP:'):
                r=dict(r,source_id=sid,_artifact=str(path.resolve()));rows.append(r)
    add(STAGE/'C_REAL月窗与市场56共享接入_v45/effective_outputs.json')
    for f in sorted((STAGE/'B_REAL财报162共享接入_v36/actual_run_v4').glob('source_*.json')):add(f)
    add(STAGE/'A_REAL月龄FAMBeta三项接入_v46/age_REAL.json','OSAP:2026.10:FirmAge')
    add(STAGE/'A_REAL月龄FAMBeta三项接入_v46/fam_REAL.json','OSAP:2026.10:FirmAgeMom')
    for n in ['MomRev','MomVol']:add(STAGE/f'C_REAL动态截面34接入_v47/monthly_run1/OSAP_2026.10_{n}.parquet',f'OSAP:2026.10:{n}')
    add(STAGE/'D_REAL历史均秩研发恢复_v43/runs/real_historical_finance_202012_v43_run1/features_REAL.parquet')
    add(STAGE/'A_REAL尾部Beta共享接入_v47/recovery_v5/beta_REAL.json','OSAP:2026.10:BetaTailRisk')
    # AAPL mapping is bounded to the saved 202012 native qualification row and the
    # prior three-stock CRSP identity evidence. No blanket ticker history bridge.
    pool=pq.ParquetFile(STAGE/'A_完整总体与市场余项_v9/decision_202012_20210104_eligible.parquet').read(columns=['permaticker','ticker_canonical']).to_pylist()
    apple=[x for x in pool if x['permaticker']==199059];assert apple==[{'permaticker':199059,'ticker_canonical':'AAPL'}]
    manifest=load(BOARD/'核查/OSAP_High52_2026-11-30/manifest.json');assert manifest['sample']['AAPL']==14593
    save('身份对齐范围.json',{'native_202012_row':apple[0],'permno':14593,'prior_identity_evidence':str((BOARD/'核查/OSAP_High52_2026-11-30/复核结果.md').resolve()),'scope':'单证券202012的有来源对照；未建立全市场有效区间身份桥，不能推广到所有年月/换股/重用代码'})
    return rows


def compare_saved(rows,selected):
    result=[]
    for r in rows:
        native=r.get('native_security_id',r.get('permaticker'))
        security=r.get('security_id','')
        if native!=199059 and security!='SHARADAR:199059':continue
        period=str(r.get('period_id',r.get('month','202012'))).replace('-','')[:6]
        if period!='202012':continue
        n=r['source_id'].split(':')[-1];point=selected.get((14593,202012),{})
        value=r.get('raw',r.get('raw_value',r.get('value',r.get('raw_decimal80_text'))))
        if r.get('raw_numerator') is not None:value=float(Fraction(int(r['raw_numerator']),int(r['raw_denominator'])))
        try:value=float(value) if value is not None else None
        except (TypeError,ValueError):value=None
        if value is not None and not math.isfinite(value):value=None
        external=point.get(n);difference=abs(value-external) if value is not None and external is not None else None
        result.append({'定义ID':r['source_id'],'证券':'AAPL','SHARADAR_ID':199059,'PERMNO':14593,'月份':202012,'本地值':value,'OSAP值':external,'绝对差':difference,'状态':r.get('state',r.get('status',r.get('value_status'))),'结果':'双方有限值_记录差异不自设验收容差' if difference is not None else '双方缺值_不算数值通过' if value is None and external is None else '缺值状态不同','本地结果文件':r['_artifact']})
    assert len({r['定义ID'] for r in result})==len(result),'duplicate local source in comparison'
    csvsave('AAPL202012_既有冻结结果与OSAP对照.csv',result)
    return result


def main():
    frozen=load(STAGE/'D_REAL统一计算入口_v46/catalog.json')['records']
    named={k.split(':')[-1]:v for k,v in frozen.items() if k.startswith('OSAP:') and not k.endswith((':Price',':STreversal'))}
    assert len(named)==63
    stats,selected=scan_panels(named)
    comparisons=compare_saved(frozen_outputs(),selected)
    save('本轮源文件读取证据.json',READS)
    save('运行统计.json',{'definitions':len(named),'published_values_confirmed':len(stats),'aapl_existing_result_definitions':len(comparisons),'aapl_both_finite':sum(r['绝对差'] is not None for r in comparisons),'aapl_missing_status_different':sum(r['结果']=='缺值状态不同' for r in comparisons),'aapl_exact_equal_finite':sum(r['绝对差']==0 for r in comparisons),'full_history_recalculation_started':False,'production_files_changed':False})
    print(json.dumps(load(OUT/'运行统计.json'),ensure_ascii=False),flush=True)


if __name__=='__main__':main()
