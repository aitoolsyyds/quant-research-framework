"""Bounded JKP daily-reference checks using the registered input and clock route."""
from copy import deepcopy
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
import json
from math import isclose,sqrt
import sys
from zipfile import ZipFile

from check_monthly_definitions import HERE,FACTORS,STAGE,AUTHORITY,AUX,REPO,COMMIT,cards
from importlib.util import module_from_spec,spec_from_file_location

BRIDGE=STAGE/'C_REAL参考日期RF五项接入_v46/bridge.py'
CORRECTIONS=FACTORS/'因子定义修正'
PRICE='JKP153:prc_highprc_252d'
CONFIG='src/jkp/data/config.py'
MAIN_RANGES={
    'ami_126d':(9536,9564),
    'rmax1_21d':(9423,9444),'rmax5_21d':(9423,9444),
    'rmax5_rvol_21d':(8455,8476),'prc_highprc_252d':(9468,9499),
}
FIELDS={
    'ami_126d':['stocks.closeadj','stocks.close','stocks.volume'],
    'rmax1_21d':['stocks.closeadj'],'rmax5_21d':['stocks.closeadj'],'rmax5_rvol_21d':['stocks.closeadj'],
    'prc_highprc_252d':['stocks.closeadj','stocks.close'],
}
PURPOSE={
    'ami_126d':'衡量六个整月内每百万美元成交额对应的日价格变化幅度，用于衡量流动性。',
    'rmax1_21d':'衡量自然月内最大一天的收益，供极端上涨及彩票型偏好研究。',
    'rmax5_21d':'衡量自然月内最大的五个日收益的均值，供极端上涨研究。',
    'rmax5_rvol_21d':'衡量月内五个最大日收益的均值相对于一年日波动的幅度，便于跨证券比较。',
    'prc_highprc_252d':'衡量最新合资格日价格接近过去十二个整月内最高价的程度，用于价格相对高点研究。',
}
RULE={
    'ami_126d':'六个自然月内取绝对日收益除以该日美元成交额，再乘一百万后求均值。'
               '至少 60 个合格超额收益行和 60 个非空成交额，日成交额为零不进入均值。',
    'rmax1_21d':'一个自然月内取筛选后的最大原日收益。至少 15 个有效超额收益行。',
    'rmax5_21d':'一个自然月内取筛选后最大的五个原日收益的算术平均。至少 15 个有效超额收益行。',
    'rmax5_rvol_21d':'本月五个最大原日收益的平均值除以过去 12 个自然月日超额收益的样本标准差。'
                    '分子至少 15 个合格行，分母至少 120 个且不能为零。',
    'prc_highprc_252d':'最近 12 个自然月的合格日中，保留最后合格日并以当日拆股调整价除以本窗最高同口径价格。'
                      '末日价格为空时结果为空。作者要求至少 120 个非空价格及价格具有变化。',
}


def load_bridge():
    spec=spec_from_file_location('_jkp_reference_final',BRIDGE)
    bridge=module_from_spec(spec)
    spec.loader.exec_module(bridge)
    return bridge


def fixture(ids):
    first=date(2019,12,31);last=date(2021,1,4)
    days=[first+timedelta(days=i) for i in range((last-first).days+1) if (first+timedelta(days=i)).weekday()<5]
    def close(day):
        return datetime(day.year,day.month,day.day,21,tzinfo=timezone.utc)
    sessions=[(d,close(d)) for d in days]
    price=[]
    for j,pid in enumerate(ids):
        v=101.
        for i,d in enumerate(days):
            if i:
                v*=1+(i%11-4+j)/1024
            at=close(days[i+1] if i+1<len(days) else d+timedelta(days=1))
            price.append(dict(origin='REAL',native_security_id=pid,security_id=f'SHARADAR:{pid}',session_date=d,
                calendar_bar_close_at=close(d),calendar_assumed_available_at=at,assumed_available_at=at,
                source_snapshot_id='ARTIFICIAL_FOR_REAL_DTO',source_observation_present=True,native_key_state='EXACT_SNAPSHOT_JOIN',
                field_issue_mask=0,published_at=None,available_at=None,closeadj=v,close=80.+i%31+j,
                volume=0. if i%23==1 else 1200.+i*3,closeadj_purpose_quality_ready=True,
                close_purpose_quality_ready=True,volume_purpose_quality_ready=True))
    def parsed(frequency):
        keys=[d.strftime('%Y%m%d') for d in days] if frequency=='daily' else sorted({d.strftime('%Y%m') for d in days})
        return dict(source_family='FF3',frequency=frequency,columns=['Mkt-RF','SMB','HML','RF'],member='ARTIFICIAL.csv',
            rows={k:dict(values={'Mkt-RF':Decimal('.01'),'SMB':Decimal('.02'),'HML':Decimal('.03'),
                                'RF':Decimal((int(k[4:6])%4+1)/1000)},
                         raw={'Mkt-RF':'1','SMB':'2','HML':'3','RF':str((int(k[4:6])%4+1)/10)},
                         source_line=i+1) for i,k in enumerate(keys)})
    return dict(price=price,daily_reference=parsed('daily'),monthly_reference=parsed('monthly'),
                sessions=sessions,test_only=True)


def independent(price, pid, monthly):
    data=[r for r in price if r['native_security_id']==pid and r['session_date']<=date(2020,12,31)]
    annual=[]
    for a,b in zip(data,data[1:]):
        d=b['session_date']
        ret=Fraction(b['closeadj'])/Fraction(a['closeadj'])-1
        rf=Fraction(monthly['rows'][d.strftime('%Y%m')]['raw']['RF'])/2100
        annual.append((d.month,ret,ret-rf,Fraction(b['close']),Fraction(b['close'])*Fraction(b['volume'])))
    dec=[r[1] for r in annual if r[0]==12]
    excess=[r[2] for r in annual]
    mean=sum(excess)/len(excess)
    std=sqrt(sum((v-mean)**2 for v in excess)/(len(excess)-1))
    top=sum(sorted(dec)[-5:])/5
    ami=[abs(ret)/dolvol*10**6 for m,ret,_,_,dolvol in annual if m>=7 and dolvol!=0]
    return dict(rmax1_21d=float(max(dec)), rmax5_21d=float(top), rmax5_rvol_21d=float(top)/std,
                ami_126d=float(sum(ami)/len(ami)),prc_highprc_252d=float(annual[-1][3]/max(r[3] for r in annual)))


def original(runtime,sid,case):
    runtime.prepare(case['price'],case['daily_reference'],case['monthly_reference'],case['sessions'],test_only=True)
    return runtime.calculate(sid)['rows']


def main():
    bridge=load_bridge()
    runtime=bridge.Runtime()
    sys.path.insert(0,str(CORRECTIONS))
    from current import calculate_corrected
    from jkp_price_to_high_v2 import VERSION
    ids=bridge.PLAN['ids'];case=fixture(ids)
    expected={f'SHARADAR:{pid}':independent(case['price'],pid,case['monthly_reference']) for pid in ids}
    results={};undetermined=deepcopy(case);undetermined['monthly_reference']['rows'].pop('202012')
    missing=deepcopy(case)
    bad=next(r for r in missing['price'] if r['native_security_id']==ids[0] and r['session_date']==date(2020,12,31))
    bad.update(close=None,close_purpose_quality_ready=False)
    old=original(runtime,PRICE,missing)
    fresh=calculate_corrected(PRICE,missing)['rows']
    assert old[0]['status']=='VALID' and old[0]['raw'] is not None
    assert fresh[0]['status']=='NULL' and fresh[0]['raw'] is None
    assert [r['raw'] for r in fresh[1:]]==[r['raw'] for r in old[1:]]
    catalog=json.loads((STAGE/'D_REAL统一计算入口_v46/catalog.json').read_text())['records']
    jkp=cards()
    with ZipFile(AUTHORITY/'jkp_official_pinned.zip') as z:
        source={path:z.read(f'jkp-data-{COMMIT}/{path}') for path in (AUX,CONFIG)}
    aux=source[AUX].decode()
    cfg=source[CONFIG].decode()
    assert 'col("prc_adj").sort_by("date").last() / col("prc_adj").max()' in aux
    assert 'rmax5_rvol_21d=col("rmax5_21d") / col("rvol_252d")' in aux
    assert all(s in cfg for s in ('("_21d", 15,','("_126d", 60,','("_252d", 120,','RET_MIN_STD = 1e-6'))
    assert 'CONSTANT_MAX_ZERO_FRAC = 0.9' in aux and 'ret_exc").cast(pl.Float64).std()' in aux
    for sid in bridge.PLAN['source_ids']:
        name=sid.split(':')[1]
        entry=catalog[sid];card=jkp[sid]
        if sid==PRICE:
            rows=calculate_corrected(sid,case)['rows']
            prior=original(runtime,sid,case)
            assert [r['raw'] for r in rows]==[r['raw'] for r in prior]
            held=calculate_corrected(sid,undetermined)['rows']
            version=VERSION
        else:
            rows=original(runtime,sid,case)
            held=original(runtime,sid,undetermined)
            version=entry['effective_project_version']
        note=RULE[name]+(' 项目按已核日历，以 closeadj 的日比值构造收益，以 FF3 确定可用参考日期，'
            '用同月月度无风险收益百分值除以 100、再除以 21。'
            '项目对所有来源执行月内零收益条数筛选，作者在该筛选中区分 CRSP 与 Compustat。'
            '此版本只用于已完成期间复核。')
        if sid==PRICE:
            note+=' 当前修正恢复作者对末日空值的处理。'
        if sid!=PRICE:
            note+=' 原收益样本标准差不超过 1e−6 或零收益比例至少 90% 时不产出该窗口统计。'
        start,end=MAIN_RANGES[name]
        link=f'{REPO}/{AUX}#L{start}-L{end}'
        out=[]
        for row in rows:
            want=expected[row['security_id']][name]
            assert row['status']=='VALID' and isclose(row['raw'],want,rel_tol=1e-12,abs_tol=1e-12),(sid,row['status'],row['raw'],want)
            out.append(dict(security_id=row['security_id'],actual=[row['raw']],expected=want,counts=row['counts']))
        assert all(r['status']=='HELD' and r['raw'] is None for r in held)
        bound={'missing_monthly_RF':'HELD'}
        if sid==PRICE:
            bound.update(original_incorrect_previous_price=old[0]['raw'],corrected_missing_last_price='NULL',
                         unchanged_complete_price_and_other_securities=True)
        results[sid]=dict(purpose=PURPOSE[name],original_purpose=card['economic_explanation_zh'],
            formula=card['formula']['catalog_version_expression'],verified_formula=note,author=link,
            author_references=[link,f'{REPO}/{CONFIG}#L234-L246',f'{REPO}/{AUX}#L9158-L9244'],
            author_source_sha256={k:sha256(v).hexdigest() for k,v in source.items()},route_version=version,
            local_route=str((CORRECTIONS/'jkp_price_to_high_v2.py' if sid==PRICE else BRIDGE).relative_to(FACTORS)),
            actual_fields=FIELDS[name],output_unit=rows[0]['output_unit'],
            source_to_local_output=[{'project':x,'scalar_type':entry['raw_kind_contract']} for x in entry['components']],
            status='VERIFIED_WITH_PROJECT_CONVENTION',checks=out,boundary=bound,
            cloud_note=f'V1.2 定义验收。{PURPOSE[name]} {note} 版本 <code>{version}</code>。[作者源码]({link})。')
        print(sid,flush=True)
    (HERE/'参考与极值5_当前权威定义.json').write_text(
        json.dumps(dict(definitions=results,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
