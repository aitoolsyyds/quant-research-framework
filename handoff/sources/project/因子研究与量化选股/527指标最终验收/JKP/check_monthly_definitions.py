"""Check the 34 frozen JKP monthly/market routes against the authors' pinned version."""
import ast
from copy import deepcopy
from datetime import date, datetime, timezone
from fractions import Fraction
from hashlib import sha256
import json
from math import exp, fsum, isclose, log, pi, sqrt
from pathlib import Path
import sys
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/'OSAP'))
from check_return_definitions import STAGE, AUTHORITY, FACTORS, load, mindex, synthetic

COMMIT = '8477adf3071e5e79bcae18d0c11e2cf2fd1f84be'
REPO = f'https://github.com/bkelly-lab/jkp-data/blob/{COMMIT}'
AUX = 'src/jkp/data/aux_functions.py'
LIT = FACTORS/'资料整理/全量因子指标目录_2026-12-01/literature'
BRIDGE = STAGE/'C_REAL月窗与市场56共享接入_v45/bridge.py'
LATE = datetime(2099,1,1,tzinfo=timezone.utc)
RANGES = {'prc':[('documentation/documentation.tex',778,778)],
          'bidaskhl_21d':[(AUX,7841,8063),('src/jkp/data/main.py',192,198)],
          'rvolhl_21d':[(AUX,7841,8063),('src/jkp/data/main.py',192,198)],
          'ret':[(AUX,6941,6961),(AUX,7051,7105)],
          'seas':[(AUX,6901,6938),(AUX,7082,7122)]}


def cards():
    return {row['catalog_id']:row for name in ['jkp153_root_reviewed_v3.json','extension/jkp_extension251_complete_cards.json']
            for row in json.loads((LIT/name).read_text())}


def author_files(archive):
    def read(name):
        return archive.read(f'jkp-data-{COMMIT}/{name}')

    aux=read(AUX)
    original=(LIT/'sources/jkp'/AUX).read_bytes()
    assert aux==original
    definitions={node.name:node for node in ast.parse(aux).body if isinstance(node,ast.FunctionDef)}
    monthly=definitions['market_chars_monthly']
    for node in monthly.body:
        if isinstance(node,ast.Assign) and any(isinstance(target,ast.Name) and target.id=='mom_rev_lags' for target in node.targets):
            return_pairs={tuple(pair) for pair in ast.literal_eval(node.value)}
        if isinstance(node,ast.For) and any(isinstance(inner,ast.Call) and isinstance(inner.func,ast.Name) and inner.func.id=='seasonality' for inner in ast.walk(node)):
            season_pairs={tuple(pair) for pair in ast.literal_eval(node.iter)}
    source=aux.decode()
    assert 'col("count") > j' in source and 'col("count") >= (end_year * 12)' in source
    assert 'col("ret_x").shift(i)).is_not_null()' in source and 'ri_x=((1 + pl.coalesce(["ret_x", 0])).cum_prod())' in source
    assert '.filter(col("count") > __min_obs)' in source
    main_tree=ast.parse(read('src/jkp/data/main.py'))
    call=next(n for n in ast.walk(main_tree) if isinstance(n,ast.Call)
              and isinstance(n.func,ast.Name) and n.func.id=='bidask_hl')
    assert ast.literal_eval(call.args[-1])==10
    assert 'Price per share in USD (unadjusted;' in read('documentation/documentation.tex').decode()
    return read,return_pairs,season_pairs


def monthly_expected(name,rows,spec,pairs,seasons):
    months={mindex(r['session_date']):Fraction(r['closeadj']) for r in rows}
    t=max(months)
    if name.startswith('ret_'):
        _,j,i=name.split('_')
        j,i=int(j),int(i)
        assert (i,j) in pairs and (spec['i'],spec['j'],spec['minimum_count'])==(i,j,j+1)
        expected=months[t-i]/months[t-j]-1
        tested=range(i,j)
        note=(f'衡量滞后 {j} 月价格到滞后 {i} 月价格的累计变动。作者用 RI[t−{i}]／RI[t−{j}]−1，'
              f'需连续日历槽数大于 {j}，分母非零且近端原收益有效。作者的累计指数可对内部空收益填零。'
              '项目用严格交易月末的 closeadj 价格指数构造各月收益，需区间全可确认，未知不填零。')
        purpose=f'衡量截至指定较近月份的历史价格变化，用于比较滞后 {j} 月至 {i} 月区间的动量或反转。'
        group='ret'
    else:
        _,s,end=name.split('_')
        s=int(s);e=int(end[:-2]);part=end[-2:]
        assert (s,e) in seasons and (spec['s'],spec['e'],spec['part'],spec['minimum_count'])==(s,e,part,e*12)
        full=set(range(12*(s-1),12*e))
        annual={y*12-1 for y in range(s,e+1)}
        assert set(spec['all_lags'])==full and set(spec['annual_lags'])==annual
        used=annual if part=='an' else full-annual
        tested=annual if part=='an' else full
        expected=sum((months[t-lag]/months[t-lag-1]-1 for lag in used),Fraction())/len(used)
        mode='同月' if part=='an' else '非同月'
        note=(f'作者源码按形成期所在行作基准，取第 {s} 至 {e} 年段的{mode}收益。最少 {12*e} 个连续月历槽，'
              f'固定分母为 {len(used)}。非同月版先全窗相加再减同月和，故同月空值也会传递。'
              '项目用已知的交易月末 closeadj 比值构成收益，对未知输入暂缓。')
        purpose=f'比较过去第 {s} 至 {e} 年中{mode}收益，衡量价格收益的季节性。'
        group='seas'
    return expected,tested,note,purpose,group


def spread_samples(engine,native):
    result={}
    for n in [10,11,17]:
        data=synthetic(native,start=2020,month_days=n)
        data=[r for r in data if r['session_date']>=date(2020,11,23)]
        for j,row in enumerate(data):
            mid=100+(j%5)*.25
            row.update(high=mid+2.,low=mid-2.,close=mid,volume=100.+j)
        # All prior close prices are inside the next range. Independently form both daily estimators.
        c=3-2*sqrt(2);k=sqrt(8/pi);sigmas=[];spreads=[]
        for a,b in zip(data,data[1:]):
            assert b['low']<=a['close']<=b['high']
            B=log(a['high']/a['low'])**2+log(b['high']/b['low'])**2
            G=log(max(a['high'],b['high'])/min(a['low'],b['low']))**2
            x=exp((sqrt(2)-1)*sqrt(B)/c-sqrt(G/c))
            spreads.append(max(0.,2*(x-1)/(x+1)))
            sigmas.append(max(0.,(sqrt(B/2)-sqrt(B))/(k*c)+sqrt(G/(k*k*c))))
        for sid,measurements in [('JKP153:bidaskhl_21d',spreads),('JKP-EXT251:rvolhl_21d',sigmas)]:
            want=fsum(measurements)/n if n>10 else None
            row=engine.prepare(data,[],test_only=True).calculate(sid,native)
            assert row['details']['spread_count']==n
            if want is None:
                assert row['status']=='SOURCE_NULL' and row['raw'] is None
            else:
                assert row['status']=='FINITE' and isclose(row['raw'],want,abs_tol=1e-12)
            result.setdefault(sid,[]).append(dict(actual=[row['raw']],expected=want,status=row['status'],spread_count=n))
    data[-1]['low_purpose_quality_ready']=False
    for sid in result:
        held=engine.prepare(data,[],test_only=True).calculate(sid,native)
        assert held['status']=='HELD' and held['raw'] is None
    return result


def main():
    bridge=load(BRIDGE);engine=bridge.Engine();native=bridge.PLAN['ids'][0]
    main_rows=synthetic(native,start=1999)
    t=mindex(main_rows[-1]['session_date'])
    ends={mindex(row['session_date']):i for i,row in enumerate(main_rows)}
    specs=engine.m.SPECS
    catalog=json.loads((STAGE/'D_REAL统一计算入口_v46/catalog.json').read_text())['records']
    jkp=cards();results={}
    hl=spread_samples(engine,native)
    with ZipFile(AUTHORITY/'jkp_official_pinned.zip') as archive:
        read,pairs,seasons=author_files(archive)
        for sid,entry in catalog.items():
            if not sid.startswith('JKP') or entry['batch_id']!='MONTH56':
                continue
            name=sid.split(':')[1]
            if sid in specs:
                spec=specs[sid]
                cfg=spec['parameters']
                want,lags,note,purpose,group=monthly_expected(name,main_rows,cfg,pairs,seasons)
                row=engine.prepare(main_rows,[],test_only=True).calculate(sid,native)
                assert row['status']=='FINITE' and isclose(row['raw'],float(want),rel_tol=1e-12,abs_tol=1e-12),(sid,row['status'],row['raw'],want)
                assert set(row['details']['selected_calendar_lags'])==set(lags)
                checks=[dict(actual=[row['raw']],expected_exact=str(want))]
                last=max(lags)
                late=deepcopy(main_rows)
                late[ends[t-last]]['assumed_available_at']=LATE
                row=engine.prepare(late,[],test_only=True).calculate(sid,native)
                assert row['status']=='HELD' and row['raw'] is None
                short=[r for r in main_rows if mindex(r['session_date'])>=t-cfg['minimum_count']+2]
                row=engine.prepare(short,[],test_only=True).calculate(sid,native)
                assert row['reason']=='INSUFFICIENT_MONTH_COUNT' and row['raw'] is None
                boundary=['late_required_month_endpoint_held','minimum_calendar_count_minus_one']
                fields=['stocks.closeadj'];unit='调整后价格指数收益小数'
                operator=spec['kernel']
            elif name=='prc':
                group=name
                purpose='描述期末单股名义价格，供逐股价格特征和阈值研究。'
                note='作者口径为月末未复权每股美元价格。项目用交易月末的实际未复权美元收盘；该日未获有效值时暂缓，不前填。'
                fields=['stocks.closeunadj'];unit='美元每股';operator=None
                row=engine.prepare(main_rows,[],test_only=True).calculate(sid,native)
                want=main_rows[-1]['closeunadj']
                assert row['status']=='FINITE' and row['raw']==want and want!=main_rows[-1]['closeadj']
                checks=[dict(actual=[row['raw']],expected=want)]
                late=deepcopy(main_rows);late[-1]['assumed_available_at']=LATE
                row=engine.prepare(late,[],test_only=True).calculate(sid,native)
                assert row['status']=='HELD' and row['raw'] is None
                boundary=['unadjusted_USD_field_selected','late_nominal_quote_held']
            else:
                group=name;operator=None
                checks=hl[sid]
                measure='价差' if name=='bidaskhl_21d' else '日波动'
                purpose=f'利用相邻两日的高低价范围及跳空调整数据估计{measure}，用于月度流动性与波动研究。'
                note=(f'按 Corwin–Schultz 用双日高低价计算{measure}，负估计截为零。按自然月取日估计均值，'
                      '须至少 11 个有效价差估计，两项均以价差计数。作者对交易所市场收益可用性及 CRSP 报价标识预筛。'
                      '项目用供应商同口径拆股调整高低收、成交量及质量条件界定输入，缺少可比市场标识时保留项目口径。')
                fields=['stocks.high','stocks.low','stocks.close','stocks.volume'];unit='未年化比例'
                boundary=['10_null_11_valid','shares_spread_count_gate','unresolved_low_held']
            for file,start,end in RANGES[group]:
                assert end<=len(read(file).splitlines())
            links=[f'{REPO}/{file}#L{start}-L{end}' if end!=start else f'{REPO}/{file}#L{start}' for file,start,end in RANGES[group]]
            evidence={file:sha256(read(file)).hexdigest() for file,start,end in RANGES[group]}
            card=jkp[sid];version=entry['effective_project_version']
            status='VERIFIED_WITH_PROJECT_CONVENTION'
            suffix=f' 版本 <code>{version}</code>。[作者源码]({links[0]})。'
            results[sid]=dict(purpose=purpose,original_purpose=card['economic_explanation_zh'],
                formula=card['formula']['catalog_version_expression'],verified_formula=note,author=links[0],
                author_references=links,author_source_sha256=evidence,route_version=version,
                local_route=str(BRIDGE.relative_to(FACTORS)),local_sha256=sha256(BRIDGE.read_bytes()).hexdigest(),
                local_operator=operator,actual_fields=fields,output_unit=unit,
                source_to_local_output=[{'project':x,'scalar_type':entry['raw_kind_contract']} for x in entry['components']],
                status=status,checks=checks,boundary=boundary,
                cloud_note='V1.2 定义验收。'+purpose+' '+note+suffix)
            print(sid,flush=True)
    assert len(results)==34
    (HERE/'月度与价格34_当前权威定义.json').write_text(
        json.dumps(dict(definitions=results,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
