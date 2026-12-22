"""Independent exact-rational checks of the four single-session price definitions."""
from copy import deepcopy
from fractions import Fraction
import json
from math import isclose
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
STAGE = HERE.parents[1]/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
sys.path.insert(0, str(STAGE/'C_有限窗口135共享上下文_v39'))
from component import calculate, request
from fixtures import cell, fixture

RULES = {
    'AVGPRICE': ('当日开、高、低、收四个价格的等权均值。', '(O+H+L+C)/4', {'open':1,'high':1,'low':1,'close':1}),
    'MEDPRICE': ('当日最高价与最低价的中点。', '(H+L)/2', {'high':1,'low':1}),
    'TYPPRICE': ('当日最高价、最低价和收盘价的等权均值。', '(H+L+C)/3', {'high':1,'low':1,'close':1}),
    'WCLPRICE': ('当日最高价、最低价和收盘价的加权均值，收盘价占一半权重。', '(H+L+2C)/4', {'high':1,'low':1,'close':2}),
}


def main():
    bindings = json.loads((HERE/'非形态155_官方参数与实际绑定核对.json').read_text())['rows']
    original = fixture(5)
    evidence = {}
    for name, (purpose, formula, weights) in RULES.items():
        sid = 'TALIB::'+name
        bound = bindings[sid]
        assert bound['minimum_window_or_prefix']==1 and not bound['parameter_values']
        assert {f'stocks.{x}' for x in weights} == set(bound['actual_market_fields'])
        base = calculate(request(sid), original)['rows']
        by_key = {(r['security_id'],r['period_id']):r for r in base}
        comparisons = []
        for schedule in original['schedules']:
            t = schedule['index']; period = schedule['period_id']
            for symbol in schedule['output_ids']:
                expected = sum(Fraction.from_float(cell(original,symbol,t,k)['value'])*v for k,v in weights.items())/sum(weights.values())
                actual = by_key[symbol,period]
                assert actual['status']=='VALID' and isclose(actual['raw'],float(expected),rel_tol=0,abs_tol=1e-12)
                comparisons.append({'symbol':symbol,'period':period,'expected_rational':str(expected),'observed':actual['raw']})
        t = original['schedules'][-1]['index']; period = original['schedules'][-1]['period_id']; symbol = original['ids'][0]
        boundary = {}
        for mode in ('unknown','missing','late','flat','unused'):
            data=deepcopy(original)
            target = cell(data,symbol,t,'high')
            if mode=='unknown':
                target['state']='UNKNOWN'
            elif mode=='missing':
                target.update(state='SOURCE_NULL',value=None)
            elif mode=='late':
                target['available_at']='2099-12-31T00:00:00Z'
            elif mode=='flat':
                for k in ('open','high','low','close'):
                    cell(data,symbol,t,k)['value']=13.25
            else:
                cell(data,symbol,t,'volume')['state']='UNKNOWN'
            actual = next(r for r in calculate(request(sid),data)['rows'] if r['security_id']==symbol and r['period_id']==period)
            expected = {'unknown':('HELD',None),'missing':('NULL',None),'late':('HELD',None), 'flat':('VALID',13.25),'unused':('VALID',by_key[symbol,period]['raw'])}[mode]
            assert (actual['status'],actual['raw'])==expected,(sid,mode,actual['status'],actual['raw'],expected)
            boundary[mode] = dict(status=actual['status'],value=actual['raw'])
        author=bound['official_formula']+'#L17-L54'
        note=(f'V1.2 定义验收。单个交易时段的公式为 <code>{formula}</code>。O、H、L、C 分别为开、高、低、收。'
              '实际输入使用同一拆股调整口径，输出为调整后美元每股。该函数无可选数值参数，至少需要 1 根在评分时点已可用的日线。'
              '所需字段明确缺失则输出缺失，状态未知或晚到则暂缓。平价日按公式返回该日价格。'
              f'版本 <code>{bound["effective_project_version"]}</code>。[作者源码]({author})。')
        evidence[sid]={'purpose':purpose,'formula':formula,'author':author,'route_version':bound['effective_project_version'],
                       'bound_fields':list(weights),'first_input_bar':1,'exact_rational_checks':comparisons,'boundary':boundary,
                       'status':'VERIFIED_AUTHORITY_ALIGNED','cloud_note':note}
    (HERE/'单日价格计算4_当前权威定义.json').write_text(json.dumps({'definitions':evidence,'full_history_run_started':False},ensure_ascii=False,indent=2)+'\n')
    print('4 definitions, 16 exact rational comparisons, 20 boundary checks')


if __name__=='__main__':
    main()
