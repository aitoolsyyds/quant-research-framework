"""Verify 32 registered OSAP fiscal definitions on a typed artificial filing grid."""
from calendar import monthrange
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from fractions import Fraction as F
from hashlib import sha256
import json
from pathlib import Path
import sys
from zipfile import ZipFile

from check_market_definitions import AUTHORITY, COMMIT, FACTORS, HERE, PREFIX, ROOT, STAGE

CORRECTED_CASH = {'currat','pchcurrat','salecash','DelCOA'}
QUARTERLY = {'AssetGrowth_q','CapTurnover_q','ChTax','GPlag_q','OPLeverage_q',
             'OperProfRDLagAT_q','rd_sale_q','sgr_q'}
FIELD_NAMES = {
    'assets':'期末总资产','assetsc':'期末流动资产','cor':'营业成本','depamor':'折旧及摊销','inventory':'存货',
    'investmentsc':'流动投资','investmentsnc':'非流动投资','liabilitiesc':'流动负债','ppnenet':'净物业厂房设备',
    'receivables':'应收账款','revenue':'营业收入','rnd':'研发费用','sgna':'销售、一般及行政费用','taxexp':'所得税费用',
}
ADJUSTMENTS = {
    'GrGMToGrSales':'本地绝对值不超过 1e−12 的分母按无效处理，再由已声明的同比分支判断。',
    'depr':'源代码仍缺净固定资产时使用 0.001。项目在金额尺度无法绑定时暂缓该分支。',
    'pchquick':'作者对两期速动比率均空的符合条件情形按日历滞后做迭代空值处理。未知财报事实暂缓。',
    'ChTax':'税费使用离散季度字段，12 个月前分母来自年度资产。当前年度报表参与行资格判断。',
    'SurpriseRD':'正强度与两个同比增长严格大于 5% 时为 1。满足基础披露条件的其他情况为 0。',
}


def fiscal_fixture(bridge, first_year=2015):
    sid = 'ARTIFICIAL:OSAP_FINAL_FISCAL'
    fields = sorted({f for s in bridge.SPECS.values() for f in (s.get('source_entry') or {}).get('numeric_fields',['assets'])})
    raw,selected,values = [],[],{}
    meta = dict(origin='ARTIFICIAL',identities={sid:dict(currency='USD',entity_scope='NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE')},
        field_contracts={f:dict(normalized_unit='currency',consumer_scale_power10=0,currency_basis='NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED') for f in fields},
        accounting={'ARY':'ANNUAL_FLOW_AND_PERIOD_END_BALANCE','ARQ':'DISCRETE_QUARTER_FLOW_AND_PERIOD_END_BALANCE'})
    dates = [date(2012,1,1)+timedelta(days=i) for i in range(4700)]
    sessions = [(d,datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc).isoformat()) for d in dates]
    for year in range(first_year,2021):
        for mode in ('ARY','ARQ'):
            for month in (12,) if mode=='ARY' else (3,6,9,12):
                rp = date(year,month,monthrange(year,month)[1])
                filing = rp+timedelta(days=42)
                tag = f'{year}-FY' if mode=='ARY' else f'{year}-Q{month//3}'
                i = len(raw)
                raw.append(dict(dimension=mode,reportperiod=str(rp),fiscalperiod=tag))
                for j,f in enumerate(fields):
                    amount = 500+(j+7)*(4*(year-2015)+month//3)+(50 if mode=='ARY' else 0)+(j%4)*3
                    values[mode,str(rp),f] = F(amount)
                    selected.append(dict(dimension=mode,reportperiod=str(rp),field=f,filing_date=str(filing),
                        assumed_available_at=str(filing+timedelta(days=1))+'T21:00:00+00:00',value=str(amount),
                        status='valid_native_fact',source_quality_state='VALID',parquet_physical_ordinal=i,
                        source_row_group=0,source_row_offset=i,prepared_locator={'part_id':'ARTIFICIAL_OSAP_FINAL_FISCAL'}))
    def context(rows=selected):
        return bridge.SelectedFiscalContext(sid,raw,rows,fields,sessions,'ARTIFICIAL')
    return sid,context,meta,values,selected


def expected(name,values):
    def A(field,years=0):
        return values['ARY',f'{2019-years}-12-31',field]
    def Q(field,lag=0):
        period = {0:'2020-09-30',3:'2020-06-30',12:'2019-09-30'}[lag]
        return values['ARQ',period,field]
    def grow(new,old):
        return new/old-1
    def delta_avg(field):
        return 2*(A(field)-A(field,1))/(A('assets')+A('assets',1))
    if name=='AssetGrowth':
        return grow(A('assets'),A('assets',1))
    if name=='AssetGrowth_q':
        return grow(Q('assets'),Q('assets',12))
    if name=='CapTurnover':
        return A('revenue',1)/A('assets',2)
    if name=='CapTurnover_q':
        return Q('revenue')/Q('assets',3)
    if name in {'ChInv','DelLTI','DelSTI'}:
        return delta_avg({'ChInv':'inventory','DelLTI':'investmentsnc','DelSTI':'investmentsc'}[name])
    if name=='ChNCOA':
        def operating_assets(i):
            return A('assets',i)-A('assetsc',i)-A('investmentsnc',i)
        return (operating_assets(0)-operating_assets(1))/A('assets',1)
    if name=='ChTax':
        return (Q('taxexp')-Q('taxexp',12))/A('assets',1)
    if name=='GPlag':
        return (A('revenue')-A('cor'))/A('assets',1)
    if name=='GPlag_q':
        return (Q('revenue')-Q('cor'))/Q('assets',3)
    if name in {'GrGMToGrSales','GrSaleToGrInv','GrSaleToGrOverhead','GrSaleToGrReceivables'}:
        def increase(field):
            vals = [A('revenue',i)-A('cor',i) if field=='gross_profit' else A(field,i) for i in range(3)]
            return grow(vals[0],(vals[1]+vals[2])/2)
        if name=='GrGMToGrSales':
            return increase('gross_profit')-increase('revenue')
        field = {'GrSaleToGrInv':'inventory','GrSaleToGrOverhead':'sgna','GrSaleToGrReceivables':'receivables'}[name]
        return increase('revenue')-increase(field)
    if name in {'OPLeverage','OPLeverage_q'}:
        step = A if name=='OPLeverage' else Q
        return (step('cor')+step('sgna'))/step('assets')
    if name=='OperProfRDLagAT':
        return (A('revenue')-A('cor')-A('sgna')+A('rnd'))/A('assets',1)
    if name=='OperProfRDLagAT_q':
        return (Q('revenue')-Q('cor')-Q('sgna')+Q('rnd'))/Q('assets',3)
    if name=='SurpriseRD':
        now,prev=A('rnd'),A('rnd',1)
        return F(int(now/A('revenue')>0 and now/A('assets')>0 and
                     grow(now,prev)>F(1,20) and grow(now/A('assets'),prev/A('assets',1))>F(1,20)))
    if name in {'depr','pchdepr'}:
        now = A('depamor')/A('ppnenet')
        return now if name=='depr' else grow(now,A('depamor',1)/A('ppnenet',1))
    if name=='pchgm_pchsale':
        return grow(A('revenue')-A('cor'),A('revenue',1)-A('cor',1))-grow(A('revenue'),A('revenue',1))
    if name in {'quick','pchquick'}:
        now = (A('assetsc')-A('inventory'))/A('liabilitiesc')
        return now if name=='quick' else grow(now,(A('assetsc',1)-A('inventory',1))/A('liabilitiesc',1))
    if name in {'saleinv','salerec','pchsaleinv'}:
        field = 'receivables' if name=='salerec' else 'inventory'
        now = A('revenue')/A(field)
        return grow(now,A('revenue',1)/A(field,1)) if name=='pchsaleinv' else now
    if name=='rd_sale':
        return A('rnd',1)/A('revenue',1)
    if name=='rd_sale_q':
        return Q('rnd',12)/Q('revenue',12)
    if name=='sgr':
        return grow(A('revenue'),A('revenue',1))
    if name=='sgr_q':
        return grow(Q('revenue'),Q('revenue',12))
    raise ValueError(name)


def special_boundaries(name,bridge,context,request,meta,selected,values):
    cases = {
        'OPLeverage':('sgna','ARY','2019-12-31',None,'FINITE',
            values['ARY','2019-12-31','cor']/values['ARY','2019-12-31','assets']),
        'OPLeverage_q':('sgna','ARQ','2020-09-30',None,'FINITE',
            values['ARQ','2020-09-30','cor']/values['ARQ','2020-09-30','assets']),
        'ChNCOA':('investmentsnc','ARY',None,None,'FINITE',
            (values['ARY','2019-12-31','assets']-values['ARY','2019-12-31','assetsc']
            -values['ARY','2018-12-31','assets']+values['ARY','2018-12-31','assetsc'])/values['ARY','2018-12-31','assets']),
        'GPlag_q':('assets','ARQ','2020-06-30',0,'SOURCE_NULL',None),
        'rd_sale':('rnd','ARY','2018-12-31',0,'SOURCE_NULL',None),
        'rd_sale_q':('rnd','ARQ','2019-09-30',0,'SOURCE_NULL',None),
        'SurpriseRD':('rnd','ARY',None,100,'FINITE',F(0)),
        'depr':('ppnenet','ARY',None,None,'HELD',None),
    }
    if name not in cases:
        return {}
    field,dim,rp,new,state,target = cases[name]
    changed = deepcopy(selected)
    for fact in changed:
        if fact['field']==field and fact['dimension']==dim and (rp is None or fact['reportperiod']==rp):
            if new is None:
                fact.update(value=None,status='missing_source',source_quality_state='SOURCE_NULL')
            else:
                fact['value'] = str(new)
    row = bridge.calculate(request,context(changed),meta)
    actual = F(row['raw_exact']) if row['raw_exact'] is not None else None
    assert row['state']==state and actual==target,(name,row['state'],row['reason'],actual,target)
    return dict(field=field,dimensions=dim,reportperiod=rp,state=state,value=row['raw_exact'],reason=row['reason'])


def main():
    runtime = STAGE/'B_REAL财报162共享接入_v36'
    sys.path.insert(0,str(runtime))
    import bridge
    sid,context,meta,values,selected = fiscal_fixture(bridge)
    registered = json.loads((STAGE/'D_REAL统一计算入口_v46/catalog.json').read_text())['records']
    cards = {r['source_id']:r for r in json.loads((FACTORS/'资料整理/全量因子指标目录_2026-12-01/osap/osap_331_source_cards_v1.0.0.json').read_text())}
    audits = json.loads((AUTHORITY/'逐项证据与未决口径.json').read_text())
    baseline = context()
    report = {}
    with ZipFile(AUTHORITY/'osap_official_pinned.zip') as archive:
        for source_id,e in sorted(registered.items()):
            if not source_id.startswith(PREFIX) or e['batch_id']!='FISCAL162':
                continue
            name = source_id.removeprefix(PREFIX)
            if name in CORRECTED_CASH:
                continue
            card = cards[source_id]
            source = card['sources']['implementation']
            locator = ROOT+source['local_path'].split(ROOT,1)[1]
            fixed = archive.read(locator)
            assert source['commit']==COMMIT and sha256(fixed).hexdigest()==source['sha256'] and name in fixed.decode()
            cfg = bridge.SPECS[source_id]
            a = audits[source_id]
            assert e['contract_hash']==a['catalog_contract_hash'] and e['effective_project_version']==cfg['project_version']
            op = a['native_operator']
            p = Path(op['path'])
            assert sha256(p.read_bytes()).hexdigest()==op['sha256']
            field_set = bridge.effective_fields(cfg)
            assert set(field_set)==set(a['roles']['fields']),(source_id,field_set,a['roles']['fields'])
            request = bridge.request(source_id,sid,'ARTIFICIAL')
            row = bridge.calculate(request,baseline,meta)
            target = expected(name,values)
            assert row['state']=='FINITE' and F(row['raw_exact'])==target,(source_id,row['state'],row['raw_exact'],target)
            used = {x['field'] for x in row['used']}
            assert set(field_set).issubset(used),(source_id,field_set,used)
            changed = deepcopy(selected)
            field = field_set[0]
            for x in changed:
                if x['field']==field:
                    x.update(value=None,status='HELD_UNKNOWN',source_quality_state='HELD')
            rejected = bridge.calculate(request,context(changed),meta)
            assert rejected['state']=='HELD' and rejected['raw_exact'] is None,(source_id,rejected['state'],rejected['reason'])
            branch = special_boundaries(name,bridge,context,request,meta,selected,values)
            purposes = card['use_and_applicability']['purpose']
            formula = card['definition']['precise_implementation_formula']
            model_note = ('项目使用离散季度财报，逐字段根据申报与季度模型时点确定可用性。' if name in QUARTERLY else
                          '项目使用同币种年报与逐字段可用时点，按年度模型的日历月映射计算。')
            field_note = '本地实际读取'+ '、'.join(FIELD_NAMES[f] for f in field_set)+'。'
            special = ADJUSTMENTS.get(name,'')
            if name in {'GPlag','GPlag_q','GrGMToGrSales','GrSaleToGrInv','GrSaleToGrOverhead','GrSaleToGrReceivables','OPLeverage','OperProfRDLagAT','OperProfRDLagAT_q','OPLeverage_q','pchgm_pchsale'}:
                special += '项目的营业收入及营业成本按供应商字段定义绑定。'
            v = e['effective_project_version']
            note = (f'V1.2 定义验收。作者窗口为{card["definition"]["window_and_minimum"]}。'
                    +model_note+field_note+special+f'未知质量的必需字段暂缓。版本 <code>{v}</code>。[作者源码]({source["url"]})。')
            bound = {'unknown_required_field':field,'reason':rejected['reason'],'status':rejected['state']}
            if branch:
                bound['author_or_project_special_branch'] = branch
            report[source_id] = dict(purpose=purposes,formula=formula,author=source['url'],author_source_sha256=source['sha256'],
                author_fields=card['definition']['required_inputs'],author_windows=card['definition']['window_and_minimum'],
                author_missing=card['definition']['missing_cleaning_and_discrepancy'],actual_fields=field_set,
                actual_field_role_bindings=a['native_role_bindings'],numeric_operator=op,calendar_model=a['native_model'],
                route_version=v,output_unit=card['definition']['units'],source_to_local_output=[{'project':e['components'][0],'scalar_type':'rational_exact'}],
                checks=[dict(expected_exact=str(target),actual=[row['raw_exact']],
                    input_reports=[{k:x.get(k) for k in ('field','reportperiod','dimension','requested_calendar_lag','model_anchor_next_session_close')} for x in row['used']])],
                boundary=bound,
                status='VERIFIED_WITH_PROJECT_CONVENTION',cloud_note=note)
            print(source_id,flush=True)
    assert len(report)==32,len(report)
    (HERE/'年季财报32_当前权威定义.json').write_text(json.dumps(dict(definitions=report,full_history_run_started=False),
                                                          ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
