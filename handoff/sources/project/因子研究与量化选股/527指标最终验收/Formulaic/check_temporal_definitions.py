"""Check the seven single-security Formulaic routes before any history run."""
from copy import deepcopy
from fractions import Fraction as F
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from math import isclose
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
FACTORS = HERE.parents[1]
STAGE = FACTORS/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
FINITE = STAGE/'C_有限窗口135共享上下文_v39'
sys.path.insert(0,str(FACTORS/'因子定义修正'))
from current import calculate_corrected, formulaic_span

OHL = ('open','high','low','close')
SLOPE = '用三个相隔 10 根的收盘价，计算 (20 根前收盘−10 根前收盘)/10−(10 根前收盘−今收)/10。'
RULES = {
 '009': (6,'用最近 5 个单日收盘差判断走势。若五个差均正或均负，取当期收盘差。其余情况取当期收盘差的负数。','拆股调整后美元／股'),
 '012': (2,'识别两根日线的成交量变化符号，与收盘价变化的负数相乘。成交量相等时系数为零。','拆股调整后美元／股'),
 '024': (200,'比较 100 日均线与 100 根前均线之差相对于 100 根前收盘价的比例。比例不超过 0.05 时，取 100 根内最低收盘减今收。其余情况取三日收盘差的负数。','拆股调整后美元／股'),
 '046': (21,SLOPE+'差大于 0.25 时取 −1，小于 0 时取 1，其余取当期收盘差的负数。','含价格尺度和固定数值的数学分数'),
 '049': (21,SLOPE+'差小于 −0.1 时取 1，其余取当期收盘差的负数。','含价格尺度和固定数值的数学分数'),
 '051': (21,SLOPE+'差小于 −0.05 时取 1，其余取当期收盘差的负数。','含价格尺度和固定数值的数学分数'),
 '101': (1,'以当期开收差除以当期最高减最低再加 0.001。该常数保留原值，绑定项目美元每股口径。','无量纲比例'),
}


def module(name):
    spec=spec_from_file_location(f'_formulaic_verify_{name}',FINITE/f'{name}.py')
    result=module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def oracle(num,bars):
    c = [F(r['fields']['close']['value']) for r in bars]
    d = c[-1]-c[-2] if len(c)>1 else None
    if num=='009':
        changes = [b-a for a,b in zip(c[-6:-1],c[-5:])]
        return d if min(changes)>0 or max(changes)<0 else -d
    if num=='012':
        v,p = [F(r['fields']['volume']['value']) for r in bars[-2:]][::-1]
        return -d*((v>p)-(v<p))
    if num=='024':
        ratio = (sum(c[-100:])-sum(c[-200:-100]))/100/c[-101]
        return min(c[-100:])-c[-1] if ratio<=F('.05') else c[-4]-c[-1]
    if num in {'046','049','051'}:
        g = (c[-21]-c[-11])/10-(c[-11]-c[-1])/10
        lower = {'046':0,'049':F('-.1'),'051':F('-.05')}[num]
        if num=='046' and g>F('.25'):
            return F(-1)
        return F(1) if g<lower else -d
    if num=='101':
        opened,h,l = (F(bars[-1]['fields'][f]['value']) for f in OHL[:3])
        return (c[-1]-opened)/(h-l+F('.001'))
    raise ValueError(num)


def main():
    catalog = json.loads((STAGE/'D_REAL统一计算入口_v46/catalog.json').read_text())['records']
    author_cards = {x['catalog_id']:x for x in json.loads((FACTORS/'资料整理/全量因子指标目录_2026-12-01/literature/formulaic101/formulaic101_complete.json').read_text())}
    authority = FACTORS/'定义权威复核_2026-12-10'
    author_pdf_hash = sha256((authority/'formulaic101_official_v3.pdf').read_bytes()).hexdigest()
    constants = {x['source_id']:x for x in json.loads((authority/'formulaic39_原PDF常数独立核对.json').read_text())}
    component,fixture = (module(name) for name in ('component','fixtures'))
    base = fixture.fixture(15)
    symbol = base['ids'][0]
    t = len(base['calendar'])-1
    originals = [r for r in base['rows'] if r['security_id']==symbol]
    report = {}
    for num,(first,formula,unit) in RULES.items():
        sid = 'FORMULAIC101:'+num
        card,entry = author_cards[sid],catalog[sid]
        binding = component.ROUTES[sid]
        assert binding['parameters']==entry['parameters']
        asserts = constants[sid]
        assert asserts['exact_equal'] and asserts['official_pdf_constants']==entry['parameters']['preserved_numeric_constants']
        assert card['source']['source_pdf_sha256']==author_pdf_hash
        assert card['minimum_history']['complete_daily_rows_under_floor_all_temporal_windows_candidate']==first
        inputs = {v['input']:[str(f) for f in v['actual_fields']] for v in binding['role_bindings']}
        request = component.request(sid)

        def at(data,index,legacy=False):
            schedule = dict(period_id=data['calendar'][index]['date'][:7].replace('-',''),index=index,
                            signal_at=data['calendar'][index]['ready_at'],output_ids=[symbol])
            data['schedules'] = [schedule]
            if sid in formulaic_span.SOURCES and not legacy:
                context = component.Context(data)
                context.reset(symbol,schedule)
                fixed = calculate_corrected(sid,context)
                return {'status':{'FINITE':'VALID','SOURCE_NULL':'NULL','HELD':'HELD'}[fixed['status']],
                        'raw':fixed['raw'],'reason_codes':[fixed['reason']]}
            rows = component.calculate(request,data)['rows']
            assert len(rows)==1 and rows[0]['component_id']==entry['components'][0]
            return rows[0]

        def compare(data,index,bars):
            value = oracle(num,bars[:index+1])
            result = at(data,index)
            assert result['status']=='VALID' and isclose(result['raw'],float(value),rel_tol=1e-12,abs_tol=1e-11),(sid,index,result['status'],result['raw'],value)
            return {'expected_exact':str(value),'actual':[result['raw']]}

        checks = [compare(base,i,originals) for i in (first-1,first,t-17,t)]
        edge = {}
        if first>1:
            short = at(base,first-2)
            assert short['status']=='NULL' and short['raw'] is None,(sid,short)
            edge['insufficient_history'] = short['status']
        for label,state in [('known_missing','NULL'),('unknown','HELD'),('late','HELD')]:
            sample = deepcopy(base)
            ix = t-4 if sid in formulaic_span.SOURCES else t
            field = 'volume' if num=='012' else 'high' if num=='101' else 'close'
            cell = fixture.cell(sample,symbol,ix,field)
            if label=='known_missing':
                cell.update(value=None,state='SOURCE_NULL')
            elif label=='unknown':
                cell['state'] = 'UNKNOWN'
            else:
                cell['available_at'] = '2099-01-01T00:00:00Z'
            result = at(sample,t)
            assert result['status']==state and result['raw'] is None,(sid,label,result)
            edge[label] = dict(index=ix,field=field,status=state)
            if sid in formulaic_span.SOURCES and label=='known_missing':
                old = at(sample,t,legacy=True)
                assert old['status']=='VALID' and old['known_null_diagnostics']
                edge['superseded_route_missing_in_span'] = {'state':old['status'],'value':old['raw']}
                assert at(base,t,legacy=True)['raw']==at(base,t)['raw']
        for j in (-1,0,1):
            example = deepcopy(base)
            series = [r for r in example['rows'] if r['security_id']==symbol]
            if num=='024':
                close = [100.]*(t-99)+[105.+j]*100
                close[t] += 1.
                close[t-5] -= 1.
            elif num in {'046','049','051'}:
                cutoff = {'046':.25,'049':-.1,'051':-.05}[num]
                close = [100.]*(t+1)
                close[t-20] = 100.+10*cutoff+j
                close[t-1] = 99.
            elif num=='009':
                close = [100.+(i*j if j else (-1)**i)/8 for i in range(t+1)]
            else:
                close = [100.+i/8 for i in range(t+1)]
            for i,(r,price) in enumerate(zip(series,close)):
                for f,delta in [('open',.125*j),('high',.5*abs(j)),('low',-.5*abs(j)),('close',0.)]:
                    r['fields'][f]['value'] = price+delta
                if num=='012':
                    r['fields']['volume']['value'] = float(1000+j*i)
            edge['branch_'+str(j)] = compare(example,t,series)
        if num=='046':
            example = deepcopy(base)
            series = [r for r in example['rows'] if r['security_id']==symbol]
            for i,r in enumerate(series):
                r['fields']['close']['value'] = 99. if i in (t-20,t-1) else 100.
            edge['negative_slope_change'] = compare(example,t,series)
        version = formulaic_span.VERSION if sid in formulaic_span.SOURCES else entry['effective_project_version']
        purpose = card['economic_explanation_zh']
        conventions = ['项目使用拆股调整后的美元每股价格，对成交量使用相同拆股基准。输入须在评分时点可用。']
        if sid in formulaic_span.SOURCES:
            conventions.append('项目要求完整的 21 根日线，已修正原入口收到窗口缺价仍产出有效值的问题。')
        note = (f'V1.2 定义验收。{formula} 完整计算至少需 {first} 根日线。输出为{unit}。'
                + ''.join(conventions)+f'所需字段明确缺失时输出缺失，未知或晚到时暂缓。版本 <code>{version}</code>。'
                +f'[原论文第 {card["source"]["printed_page"]} 页]({card["source"]["url"]})。')
        report[sid] = dict(purpose=purpose,formula=formula,author=card['source']['url'],source_pdf_sha256=author_pdf_hash,
            author_constants=asserts['official_pdf_constants'],windows=entry['parameters']['window_parameters'],
            field_roles=inputs,output_unit=unit,minimum_daily_bars=first,route_version=version,bound_frozen_route_id=binding['route_id'],
            source_to_local_output=[{'project':entry['components'][0],'scalar_type':'real'}],checks=checks,boundary=edge,conventions=conventions,
            status='VERIFIED_WITH_PROJECT_CONVENTION',cloud_note=note)
        if sid in formulaic_span.SOURCES:
            report[sid]['current_entry'] = '因子定义修正/current.py:calculate_corrected'
            report[sid]['supersedes_in_current_research'] = entry['effective_project_version']
        print(sid,flush=True)
    (HERE/'单股时序7_当前权威定义.json').write_text(json.dumps(
        dict(definitions=report,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
