"""Bind the 32 frozen Formulaic cross-section routes to the paper and verify on artificial values."""
from bisect import bisect_left,bisect_right
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from decimal import localcontext
from fractions import Fraction as F
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from math import isclose
from pathlib import Path
import re
import sys

import numpy as np

HERE = Path(__file__).resolve().parent
FACTORS = HERE.parents[1]
STAGE = FACTORS/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
DYNAMIC = STAGE/'C_REAL动态截面34接入_v47'
LITERATURE = FACTORS/'资料整理/全量因子指标目录_2026-12-01/literature/formulaic101'
AUTHORITY = FACTORS/'定义权威复核_2026-12-10'
FIELDS = ('open','high','low','close','volume')
GROUPS = [
    'C_Formulaic历史价格变化率八项_v6','C_Formulaic九项横截面组合_v4','C_横截面时序组合计算_v2',
    'C_Formulaic五项时序计算_v3','C_Formulaic018_037计算_v5',
]


def read(path):
    return json.loads(path.read_text())


def module(name,path):
    spec = spec_from_file_location(name,path)
    m = module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def ranks(values):
    sorted_values = sorted(x for x in values.values() if x is not None)
    count = len(sorted_values)
    return {k:(F(bisect_left(sorted_values,v)+bisect_right(sorted_values,v)+1,2*count)
               if v is not None else None) for k,v in values.items()}


def parse_author_trees(parser):
    paper = (AUTHORITY/'formulaic101_official_v3.txt').read_text()
    headers = list(re.finditer(r'Alpha#(\d+):',paper))
    assert [int(m[1]) for m in headers]==list(range(1,102))
    trees = {}
    for i,m in enumerate(headers):
        end = headers[i+1].start() if i+1<len(headers) else paper.index('A.1. Functions',m.end())
        expr = ' '.join(line.strip() for line in paper[m.end():end].splitlines()
                        if line.strip() and not re.fullmatch(r'\d+',line.strip()))
        trees[f'FORMULAIC101:{int(m[1]):03d}'] = parser(expr).parse()
    return trees


def fixtures(runtime):
    ids = [f'SHARADAR:{95000+j}' for j in range(6)]
    dates = []
    cursor = date(2020,12,31)
    while len(dates)<253:
        if cursor.weekday()<5:
            dates.append(cursor)
        cursor -= timedelta(days=1)
    days = sorted(dates)
    def close_at(d):
        return (datetime.combine(d,datetime.min.time(),timezone.utc)+timedelta(hours=21)).isoformat()
    calendar = [dict(period_id=d.isoformat(),close_at=close_at(d),
                     input_ready_at=close_at(days[i+1] if i+1<len(days) else date(2021,1,4))) for i,d in enumerate(days)]
    pools = []
    data = {}
    for i,day in enumerate(calendar):
        members = ids[:-1] if i%7==0 and i<len(days)-1 else ids[:]
        pools.append(dict(members=members,expected_members=members[:],unknown_candidates=[],
                          known_at=day['close_at'],bound=True,source_binding='ARTIFICIAL_POINT_IN_TIME_POOL'))
        for j,k in enumerate(ids):
            price = 97+i/16+j/8+((i*(j+5)+j*11+i*i*(j+1))%79)/8
            opened = price+((i*(j+2)+j)%17-8)/8
            volume = 800+i*3+(i%11)**2*13+((i+j*13)*29)%177+j*19
            data[k,i] = (opened,max(opened,price)+1+(i%5)/16,min(opened,price)-1-(i%6)/16,price,float(volume))
    t = len(calendar)-1

    def context(output_ids=None,scenario=None):
        schedule = dict(period_id=calendar[-1]['period_id'],asof_index=t,signal_available_at=calendar[-1]['input_ready_at'],
                        output_ids=ids[:] if output_ids is None else output_ids,eligibility_known_at=calendar[-1]['close_at'])
        ctx = runtime.RealContext(ids,calendar,deepcopy(pools),schedule,'daily',test_only=True,snapshots=['ARTIFICIAL_NO_REAL_MARKET_VALUES'])
        def leaf(k,i,f):
            value = data[k,i][FIELDS.index(f)]
            clock = calendar[i]['input_ready_at']
            locus = ('ARTIFICIAL',k,i,f)
            if i==t and k==ids[0]:
                if scenario=='missing':
                    return None,'SOURCE_NULL',clock,locus
                if scenario=='late':
                    clock = '2099-12-31T21:00:00+00:00'
            return float(value),'VALID',clock,locus
        ctx.leaf_provider = leaf
        return ctx
    return ids,pools,data,t,context


def expected_special(num,ids,data,t,math):
    if num=='033':
        return ranks({k:F(data[k,t][0])/F(data[k,t][3])-1 for k in ids})
    if num=='018':
        scalar = {}
        for k in ids:
            observations = [data[k,i] for i in range(t-9,t+1)]
            scalar[k] = math.scalar018([x[0] for x in observations],[x[3] for x in observations])
        return {k:-v if v is not None else None for k,v in ranks(scalar).items()}
    first,second = {},{}
    for k in ids:
        observations = [data[k,i] for i in range(t-200,t+1)]
        pair = math.scalar037([x[0] for x in observations],[x[3] for x in observations])
        first[k] = None if pair is None else pair[0]
        second[k] = F(observations[-1][0])-F(observations[-1][3])
    one,two = ranks(first),ranks(second)
    return {k:None if one[k] is None else one[k]+two[k] for k in ids}


def main():
    sys.path.insert(0,str(DYNAMIC))
    sys.path.insert(0,str(LITERATURE))
    from native033_overlay import NativeRuntime
    import runtime

    rt = NativeRuntime()
    ids,pools,data,t,context = fixtures(runtime)
    pools_by_t = {i:p['members'] for i,p in enumerate(pools)}
    units = {k:True for k in data}
    matrices = {name:np.array([[data[k,i][field] for i in range(t+1)] for k in ids])
                for field,name in enumerate(FIELDS)}
    catalog = read(STAGE/'D_REAL统一计算入口_v46/catalog.json')['records']
    plan = read(DYNAMIC/'readset_plan.json')['sources']
    original = module('_paper_formulaic_parser',LITERATURE/'build_formula_cards.py')
    parsed = parse_author_trees(original.Parser)
    cards = {r['catalog_id']:r for r in read(LITERATURE/'formulaic101_complete.json')}
    const = {r['source_id']:r for r in read(AUTHORITY/'formulaic39_原PDF常数独立核对.json')}
    pdf_hash = sha256((AUTHORITY/'formulaic101_official_v3.pdf').read_bytes()).hexdigest()
    bindings = {}
    for j,folder in enumerate(GROUPS):
        contract = read(STAGE/folder/'contract.json')
        ref = module(f'_formulaic_checked_oracle_{j}',STAGE/folder/'oracle.py')
        bound = (ref.SourceASTOracle(matrices,ids,pools_by_t) if j==0 else
                 ref.SourceASTOracle(data,pools_by_t,units) if j<4 else ref)
        for num,bars in contract['local_windows'].items():
            bindings[num] = (contract['operator_profile'],bound,bars,folder)
    special = bindings['018'][1]
    bindings['033'] = ({'rank':'average tied ordinal / Nvalid'},special,1,'C_033完整横截面真实计算_v1')
    report = {}
    for sid in sorted(k for k in rt.c.SPECS if k.startswith('FORMULAIC101:')):
        num = sid.rsplit(':',1)[-1]
        card,cfg,entry = cards[sid],plan[sid],catalog[sid]
        source = parsed[sid]
        assert source==card['mathematical_definition']['expression_tree']==cfg['exact_formula']['expression_tree'],sid
        assert card['source']['source_pdf_sha256']==pdf_hash
        params = entry['parameters']
        assert const[sid]['exact_equal'] and const[sid]['official_pdf_constants']==params['preserved_numeric_constants']
        profile,oracle,bars,folder = bindings[num]
        if num in {'018','033','037'}:
            expected = expected_special(num,ids,data,t,special)
        else:
            with localcontext() as ctx:
                ctx.prec = 100
                expected = {k:oracle.ev(source,k,t) for k in ids}
        actual = {r['security_id']:r for r in rt.calculate(sid,context())['rows']}
        assert set(actual)==set(ids)
        comparisons = []
        for k in ids:
            value,row=expected[k],actual[k]
            if value is None:
                assert row['status']=='NULL' and row['raw'] is None,(sid,k,row['status'],row['raw'])
            else:
                assert row['status']=='VALID' and isclose(row['raw'],float(value),rel_tol=1e-10,abs_tol=1e-11),(sid,k,row['status'],row['raw'],float(value))
            comparisons.append(dict(key=k,expected=None if value is None else float(value),actual=[row['raw']],status=row['status']))
        assert any(r['status']=='VALID' for r in actual.values()),sid
        reduced = {r['security_id']:r for r in rt.calculate(sid,context([ids[0]]))['rows']}
        assert set(reduced)=={ids[0]}
        assert (reduced[ids[0]]['raw'],reduced[ids[0]]['status'])==(actual[ids[0]]['raw'],actual[ids[0]]['status']),sid
        missing = rt.calculate(sid,context([ids[0]],'missing'))['rows'][0]
        late = rt.calculate(sid,context([ids[0]],'late'))['rows'][0]
        assert missing['status']=='NULL' and missing['raw'] is None,(sid,missing['status'],missing['raw'])
        assert late['status']=='HELD' and late['raw'] is None,(sid,late['status'],late['raw'])
        boundary = dict(expected_pool_members=len(ids),filtered_output=ids[0],
                        filtered_status=reduced[ids[0]]['status'],known_missing=missing['status'],late_input=late['status'])
        if num=='033':
            ties = context()
            original_leaf = ties.leaf_provider
            quote_ratios = dict(zip(ids,[2.,2.,3.,4.,5.,6.]))
            def tied_leaf(k,i,f):
                value,state,clock,locus = original_leaf(k,i,f)
                if i==t and f in ('open','close'):
                    value = 10*quote_ratios[k] if f=='open' else 10.
                return value,state,clock,locus
            ties.leaf_provider = tied_leaf
            by_key = {r['security_id']:r['raw'] for r in rt.calculate(sid,ties)['rows']}
            expected_ranks = dict(zip(ids,[.25,.25,.5,2/3,5/6,1.]))
            assert by_key==expected_ranks
            boundary['average_tied_ordinal_over_valid_count'] = by_key
        version = entry['effective_project_version']
        operators = card['operators_used']
        info = ['输出标的按项目资格池确定。']
        if 'rank' in operators or 'scale' in operators:
            info.append('截面运算按各依赖日自身的参考池计算。')
        if 'rank' in operators or 'ts_rank' in operators:
            info.append('秩以平均并列序位除以有效个数。')
        if 'stddev' in operators or 'covariance' in operators:
            info.append('标准差和协方差采用样本分母 N−1。')
        if 'correlation' in operators:
            info.append('相关按完整窗口的 Pearson 相关，零方差保持缺失。')
        if any(x['symbol']=='r' for x in card['inputs']):
            info.append('日收益由拆股调整收盘价计算简单变动率。')
        if num in {'053','054'}:
            info.append('论文列作当日收盘附近使用。本项目按完整日线实际可用时点计算。')
        if num=='037':
            info.append('两个排名先各自按分量所需字段形成有效参考集合，再将结果加总。')
        if num=='029':
            info.append('项目把原式 min(x,5) 固定解释为时间序列最近 5 根最小值。')
        note = (f'V1.2 定义验收。已核对论文表达式、原常量、窗口及本地入口。'
                + ''.join(info)+f'约定所需字段明确缺失时保留缺失，未知与晚到暂缓。版本 <code>{version}</code>。'
                +f'[原论文第 {card["source"]["printed_page"]} 页]({card["source"]["url"]})。')
        report[sid] = dict(purpose=card['economic_explanation_zh'],formula=card['mathematical_definition']['own_notation'],
            formula_ast=source,author=card['source']['url'],author_constants=params['preserved_numeric_constants'],
            windows=params['window_parameters'],source_pdf_sha256=pdf_hash,field_roles=entry['field_role_contract'],
            units=card['dimensional_analysis'],registered_complete_context_bars=bars,
            operator_profile=profile,operator_reference=folder,route_version=version,
            source_to_local_output=[{'project':entry['components'][0],'scalar_type':'real'}],
            checks=comparisons,boundary=boundary,
            status='VERIFIED_WITH_PROJECT_CONVENTION',cloud_note=note)
        print(sid,flush=True)
    assert len(report)==32
    (HERE/'横截面32_当前权威定义.json').write_text(json.dumps(
        dict(definitions=report,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
