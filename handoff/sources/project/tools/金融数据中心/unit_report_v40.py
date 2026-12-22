"""Reconcile the intersection of security-class and two-sided jump attributions."""
from pathlib import Path
from math import fsum
from tempfile import TemporaryDirectory
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha
from gp_months_v40 import X,bind,rows,save
from short_contact_v40 import OUT as H
from jump_class_v40 import OUT as I
from unit_diagnostic_v40 import OUT as A
from unit_verify_v40 import OUT as U
from short_pair_v40 import OUT as S
CODE=Path(__file__).resolve()
OUT=X/('短线资格与贡献-'+sha(CODE)[:12])
NOTE='原有费用与分母不变。先区分合伙权益，再对选股与同池两侧单列原价涨跌至少50%的其余价格贡献。极端样本仅用于事后解释。'

def interval(v,p):
    return ' 至 '.join(f"{float(v[p+b]):+.5f}" for b in ['lo','hi'])

def run(db,td):
    pins={}
    bind(pins,H,'2f5d3bd06d0d3a5752dba4bc2a3ca04250a29bab967f7878001fcced2b45b929','短线后续验证条件.json','历史排行覆盖.csv','旧端点检查范围.csv')
    bind(pins,I,'bd094749433546138a05b8cf817c510fee5d54aeba1f495094b2336bea020dcf','逐席登记与成交依据.csv')
    bind(pins,A,'e844361bb74d993fb9e521a883b40bdb9bf1b5d75877aad81fc9a75ac3c54fa1','名称线索.csv')
    bind(pins,U,'3d3dfb7e14c4b0cf20c5b493e532d6d059530bc0d53a3b3820a64fb9db5127a4','贡献逐项复算.csv','申报核对.csv','普通股资格隔离.csv')
    bind(pins,S,'7bc4ef4855a4b5f3d89b8aef06c017c6059506349e24662c92a273abfb891a18','短线同码两端.parquet')
    db.read_parquet(str(S/'短线同码两端.parquet')).create_view('s')
    db.read_csv(str(U/'普通股资格隔离.csv')).create_view('u')
    q=db.execute
    check(q("""select count(*),count(distinct d),countif(u.sid is not null),countif(down_r<=20),
             countif(dt2>='2021-01-01') from s left join u on u.sid=s.sid and u.signal=d and u.ticker=s.ticker""").fetchone()
          ==(4921078,1507,25544,60280,0),'clock')
    q("""copy (select s.t,s.d,s.sid,s.ticker,s.dt1,s.dt2,s.down_r,s.n,s.r,s.delta,
        u.sid is not null as partnership,down_r<=20 as chosen
        from s left join u on u.sid=s.sid and u.signal=s.d and u.ticker=s.ticker
        where abs(r)>=.5 order by t,d,s.sid) to ? (format csv,header)""",[str(td/'大幅涨跌与资格重合.csv')])
    moves=rows(td/'大幅涨跌与资格重合.csv')
    selected=[v for v in moves if v['chosen']=='true' and float(v['r'])>0]
    docs=rows(I/'逐席登记与成交依据.csv')
    check({(v['t'],v['d'],v['sid'],v['dt1'],v['dt2']) for v in selected if v['d'].startswith('2020')}==
       {(v['shift'],v['signal'],v['sid'],v['entry'],v['exit']) for v in docs},'2020')
    keys=lambda a:{(v['sid'],v['entry'],v['exit']) for v in a}
    check((len(docs),len(keys(docs)),len(keys([v for v in docs if v['reported_both']=='True'])),
        sum(v['auction_verified']=='True' for v in docs))==(35,24,19,0),'opening coverage')
    check(sum(int(v['days']) for v in rows(H/'历史排行覆盖.csv'))==753 and
        read(H/'短线后续验证条件.json')['allowed_to_open'] is False,'sealed')
    src=[v for v in rows(U/'贡献逐项复算.csv') if v['subset']=='all_hints']
    out=[]
    for v in src:
        if v['method']!='down_r':continue
        t=int(v['t'])
        a=[k for k in moves if k['t']==str(t)]
        def price(k):
            return float(k['r'])+(float(k['delta'] or 0) if v['scenario']=='substitution' else 0)
        b=[k for k in a if k['partnership']=='false']
        n=sum(k['chosen']=='true' and float(k['r'])>0 for k in a)
        overlap=sum(k['chosen']=='true' and k['partnership']=='true' for k in a)
        check((n,overlap)==[(88,1),(82,2)][t],'overlap')
        r=dict(t=t,scenario=v['scenario'],up=n,overlap=overlap)
        for label,subset in [('gain',[k for k in b if float(k['r'])>0]),('loss',[k for k in b if float(k['r'])<0])]:
            chosen=[k for k in subset if k['chosen']=='true']
            r[label+'_selected_n']=len(chosen)
            r[label+'_pool_n']=len(subset)
            r[label+'_top']=5*fsum(map(price,chosen))/1507
            r[label+'_pool']=100*fsum(price(k)/int(k['n']) for k in subset)/1507
            r[label]=r[label+'_top']-r[label+'_pool']
        direct=q("""select fsum((if(down_r<=20,5,0)-100.0/n)*(r+if(?,coalesce(delta,0),0)))/1507
             from s anti join u on s.d=u.signal and s.sid=u.sid where abs(r)>=.5 and t=?""",
             [v['scenario']=='substitution',t]).fetchone()[0]
        check(abs(r['gain']+r['loss']-direct)<1e-12,'two-sided')
        for z in ('lo','hi'):
            r['lp_only_'+z]=float(v['residual_'+z])
            r['rest_'+z]=r['lp_only_'+z]-direct
        out.append(r)
    check(len(out)==4 and len(src)==8,'complete')
    save(td/'两侧涨跌独立分解.csv',out)
    label=['原时点','晚一天']
    name={'original':'原价','substitution':'可比处换价'}
    md=['# 短线反转的结果有多稳？','',
        '反转前 20 只在原定开盘有正的已知差，晚一天就不稳。单列合伙权益的贡献后，晚一天的剩余部分在两种价格口径下都落后。追涨在两种时点均落后。','',
        '2015–2020 年开发段，1,508 个信号日中有 1,507 个可在两种时点比较。最后一天顺延会跨段。下表为选股相对同日可评分池的日均已知贡献差，单位为百分点。双方等权，单边估费 0.25%，另估卖出费。区间只反映未核持仓按最高二倍起始市值估费的差异，不能涵盖未知收益、实际滑点或成交失败。','',
        '## 哪些证券影响判断','',
        '33 份申报把 15 个代码指向有限合伙权益，另核对 4 份名称或转板资料。其中 12 个曾入选。追涨 157 席、反转 206 席，合计 363 席，单是 MCEP 就有 193 席。长线共同评分池未命中这 15 个代码。仅核实本组，不能排除其他错分。转板计划仍需实际交易所记录确认。','',
        '|方法|开盘|价格|原名单|单列合伙权益后的其余部分|','|---|---|---|---:|---:|',
        *[f"|{'追涨' if v['method']=='up_r' else '反转'}|{label[int(v['t'])]}|{name[v['scenario']]}|{interval(v,'prior_')}|{interval(v,'residual_')}|" for v in src],'',
        '换价时只在同码两端有可比行情处替换并重估换手。再按冻结权重单列选股与对照两端的合伙权益价格及已计现金项，保留缺口及该情景的费用。没有补位或重排，这些数值不能当成修正股票池后的收益。','',
        '## 少数极端涨跌的影响','',
        '按原报价标识涨跌幅绝对值至少 50% 的窗口。先单列上述合伙权益，再从双方各自单列其余大涨与大跌的价格贡献。两类交叉的席位只计一次。同一交易日其余股票仍保留原权重。','',
        '|反转开盘|价格|合伙权益与大涨重合|其余大涨席|其余大跌席|两类影响均单列后的其余部分|','|---|---|---:|---:|---:|---:|',
        *[f"|{label[v['t']]}|{name[v['scenario']]}|{v['overlap']} / {v['up']}|{v['gain_selected_n']}|{v['loss_selected_n']}|{interval(v,'rest_')}|" for v in out],'',
        '这些涨跌在选股时不可预知。此表只解释结果依赖哪些事后事件，不能据此删股或预测下次回报。','',
        '2020 年原时点 18 席、晚一天 17 席上涨至少 50%，按证券及实际起止日去重后共 24 个窗口。19 个有另一来源的两端正日成交量。没有窗口能凭现有材料确认开盘竞价成交数量和实际可成交份额。见 [Nasdaq 开盘竞价记录规范](https://www.nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/NQTVITCHSpecification_5.0.pdf#page=16)。','',
        '## 验收边界','',
        '仅 C 级开发段归因。旧资料含 2021–2023 年 753 个交易日的短线排行，段内 750 天。按旧端点检查，追涨前 20 有 15 天存在基础缺口，反转有 31 天，对照池有 742 天。旧试算和回执无法证明所有人或程序从未接触后续收益。继续封存，五种方法尚无一种通过独立有效性验证。','',
        f'[申报索引](../{U.name}/申报核对.csv) · [逐日资格](../{U.name}/普通股资格隔离.csv) · [代码与席位](../{A.name}/名称线索.csv) · [贡献复算](../{U.name}/贡献逐项复算.csv) · [两侧分解](两侧涨跌独立分解.csv) · [极端窗口](大幅涨跌与资格重合.csv) · [成交依据](../{I.name}/逐席登记与成交依据.csv) · [独立性条件](../{H.name}/短线后续验证条件.json)']
    (td/'短线资格与贡献.md').write_text('\n'.join(md)+'\n')
    return pins,dict(windows=24,positive_daily_volume=19,auction_verified=0,days=1507,seats=363,independently_validated_methods=0)
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,stats=run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,stats=stats,grade='C',formal=False,
                   note=NOTE,files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/k)==h for k,h in doc['files'].items()) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['stats'])

