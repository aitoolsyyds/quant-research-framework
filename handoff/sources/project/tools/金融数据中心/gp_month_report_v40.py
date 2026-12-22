"""Readback, independent common-date checks and user-facing results."""
from pathlib import Path
from tempfile import TemporaryDirectory
from decimal import Decimal as D
import csv
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,inputs,METHODS
from gp_months_v40 import OUT as Z,X,bind,rows,save
from gp_basis_pair_v40 import OUT as B
from gp_key_rights_v40 import OUT as R
from gp_seat_checks_v40 import OUT as A
from gp_open_pair_v40 import OUT as J
from kibot_reference import inventory,BRANCH,LEDGER
CODE=Path(__file__).resolve()
OUT=X/('长线关键月份复验-'+sha(CODE)[:12])
NOTE='2015–2020 C 级研究，按原榜逐笔诊断。异源同码、历史资格、总回报、成交及有效性分开。'
def run(db,td):
    pins=inputs(db)
    db.fetchall()
    for root,h in [(Z,'be9649077707d2cf2c9d32935e9c2145700734a96c6ed623e8808d33d057d1ac'),(R,'f177b0f2346a77a262e35bb4d906fd8588c0b3dd39891b6d0148be461d1321f0'),(A,'61bf98ebc5e0204139231e0ca67322433de2057609245ede1bd8228258ba4cad'),
                  (J,'45ea0ee3d1a2bbf4f7eab32f854b0ac3d76d655c1ff1c52fdacc2aa7472ade62'),(B,'c916fa1a650c5e6fe2e3a720f30b79299cf1049ce162845b3592fd8ad385fc80')]:
        bind(pins,root,h,*read(root/'复验.json')['files'])
    q=db.execute
    db.read_csv(str(B/'双时点逐股.csv')).create_view('c')
    q("""create temp table test as select t,d,count(*) n_rows,countif(diff is not null) covered,
          fsum(100*((last/(first*basis))-(y/x))*(if(cg<=(n+4)//5,1./((n+4)//5),0.)-1./n)) delta
          from c group by t,d""")
    check(q('select count(*),sum(n_rows),sum(covered) from test').fetchone()==(140,55396,29020),'records')
    data=rows(B/'单位一致后贡献变化.csv')
    for t,impact in q('select t,avg(delta) from test group by t').fetchall():
        [z]=[r for r in data if r['segment']=='all' and r['method']=='cg' and r['scope']=='fifth' and int(r['shift'])==t]
        check(abs(float(z['change'])-impact)<1e-10,'matched impact')
    sec=rows(R/'权益逐股.csv')
    new=-(D('.205')/D('109.132')/380+D('.045')/D('62.57')/420+((D('12.02')+D('21.99')/8)/D('10.10')-1)/380)*100/70
    check(abs(new-sum(D(z['new_pp']) for z in sec if z['new_pp'])/70)<D('1e-12'),'rights')
    [bar]=q("""select open::double,high::double,low::double,close::double,volume::double from stocks
       where ticker='MNRO' and date='2019-01-02'""").fetchall()
    pins[str(LEDGER)]=sha(LEDGER)
    reg=inventory()
    raw=[]
    for kind in ('raw','split','full'):
        p=BRANCH/'raw/kibot'/kind/'MNRO.csv'
        check(sha(p)==reg[kind]['MNRO']['sha256'],'reference')
        pins[str(p.resolve())]=sha(p)
        with p.open() as f:
            for line,rec in enumerate(csv.reader(f),1):
                if rec[0]=='01/02/2019':
                    raw.append(dict(mode=kind,record=line,op=rec[1],high=rec[2],low=rec[3],close=rec[4],vol=rec[5]))
                    break
    check(len(raw)==3 and all([float(z[k]) for k in ['high','low','close']]==list(bar[1:4])
        and float(z['op'])!=bar[0] for z in raw[:2]),'OHLC gap')
    raw.append(dict(mode='primary',record='MNRO 2019-01-02',op=bar[0],high=bar[1],low=bar[2],close=bar[3],vol=bar[4]))
    save(td/'开盘分歧.csv',raw)
    legs=q("""select d,n,cm,cg,eq,x,y,first,last from c where ticker='MNRO' and t=0
            and (dt1=date '2019-01-02' or dt2=date '2019-01-02') order by d""").fetchall()
    check(len(legs)==2 and min(min(x[2:5]) for x in legs)>20,'MNRO seats')
    effects=[-(r[8]/r[7]-r[6]/r[5])*100/r[1] for r in legs]
    fixed=[z for z in data if z['scope']=='top20' and z['segment']=='all']
    check(len(fixed)==6 and all(float(z['with_other_hi'])<0 for z in fixed),'long results')
    def span(r,a,b,dp=3):
        return ' 至 '.join(f'{float(r[k]):+.{dp}f}' for k in (a,b))
    tab='\n'.join(f"|{METHODS[z['method']]}|{['原定','晚一天'][int(z['shift'])]}|{z['chosen']} / 1,400|{span(z,'lo','hi')}|{span(z,'with_other_lo','with_other_hi')}|" for z in fixed)
    monthly=rows(A/'逐月交易压力.csv')
    focus=sorted([r for r in monthly if int(r['both_lo_rank'])<=3],key=lambda z:int(z['both_lo_rank']))
    tab2='\n'.join(f"|{r['sig']}|{r['en']} 至 {r['ex']}|{r['k']} / {r['n']}|{float(r['sel_price']):+.2f}%|{float(r['pool_price']):+.2f}%|{span(r,'both_lo','both_hi')}|" for r in focus)
    sens=rows(R/'三月及逐年敏感度.csv')
    def bounds(group,scenario,segment):
        sub={v['bound']:v['pp'] for v in sens if v['base']==group and v['scenario']==scenario and v['part']==segment}
        return span(sub,'lo','hi',4)
    extra=rows(A/'交易压力汇总.csv')
    [full]=[v for v in extra if v['part']=='all']
    [rest]=[v for v in extra if v['part']=='rest']
    check(full['fifth_full']=='10' and len(rows(J/'超全日量去重.csv'))==6,'volume')
    report=f"""# 长线盈利能力的优势集中在哪些月份？

**原定选 20 只的三种长线方法都落后于同池等权。** 把盈利能力的观察范围扩大到前 20% 之后，已知部分领先，但高度依赖少数月份。前 20% 是看到结果后的探索，不能替代原定规则或证明有效。

## 原定三榜

2015–2020 年，70 个月。下表是选股与同池等权的月均已知贡献差，单位为百分点。买卖各按单边 0.25% 另估监管卖出费，双方计费。未知持仓市值只在估费时按期初两倍限制。区间未涵盖未知回报。

|方法|开盘时点|另一来源有两端价的入选席位|原口径|可比价格换源试算|
|---|---|---:|---:|---:|
{tab}

每种时点都有 14,510 / 27,698 个同码同日窗口具备双方可算的价格。仅比较这些窗口的价格比率变化，其余保留原权重、原有缺口、现金项和费用。没有把来源一致当成当时资格通过。

## 事后探索的三个关键月

盈利能力按毛利除以总资产排序。固定原信号与同池分母，买卖同时晚一个交易日。前两列价格贡献按原分母计算，最后一列另计已知现金项与费用。

|信号日|持有窗口|入选 / 可评分|入选组价格贡献|对照价格贡献|相对已知差，百分点|
|---|---|---:|---:|---:|---:|
{tab2}

三个窗口入选组和对照都上涨，入选组涨得更多。237 个入选席位均有价格与现金项记录，榜外有 7 项价格缺口和 1 项分红待核。未能确认所有股票的开盘可成交数量。

|固定前 20% 的范围|双方按原费用|只有选股组承担原费用|
|---|---:|---:|
|完整 70 个月|{bounds('both','original','all')}|{bounds('free_pool','original','all')}|
|前 35 个月|{bounds('both','original','first')}|{bounds('free_pool','original','first')}|
|后 35 个月|{bounds('both','original','last')}|{bounds('free_pool','original','last')}|
|单列上表三期后，固定其余 67 个月|{bounds('both','original','rest')}|{bounds('free_pool','original','rest')}|

原始全期结果保留。单列上述三期后，若只对选股组的换仓额再收 0.05%，月均差为 {span(rest,'after_5bp_lo','after_5bp_hi',4)} 个百分点。该附加费只用于测试敏感度。

## 权益与价格核对

- 三笔现金收购对价均与申报相符。交易所最后有价格的日期和法律完成日分别登记。TRNX、QBAK 的场外报送支持转板线索，无法证明按原开盘成交。
- [SunPower 分拆文件](https://www.sec.gov/Archives/edgar/data/867773/000119312520231907/d36710d8k.htm)显示每 8 股对应 1 股 Maxeon。按接收方原股口径约 21.99 美元估价，不重复加计分拆现金标记。仅此项使 2020 年 7 月信号相对贡献减少约 0.122 个百分点。未确认零股现金结算。
- 分拆与两笔现金分红合计使 70 个月的月均差变动 {float(new):+.5f} 个百分点。350 项价格缺口及 3 项另缺分红的记录中，228 项有情景估值，124 项未估价，另 1 项零量日的分红再投资待核。所有未决项仍保留。
- 将 228 项试算同时纳入后，第三强信号由 2020 年 7 月末换成 2015 年 6 月末。固定原三期以外的月均差为 {bounds('both','all_trials','rest')}，重新识别三期后的其余月份为 {bounds('both','all_trials','ex_best3_again')} 个百分点。只用来判断集中程度。
- [LIVE 的公司申报](https://www.sec.gov/Archives/edgar/data/1045742/000168316816000786/live_8k.htm)载明六股并一股。异源 2.40 美元须按 14.40 美元口径对比 23.34 美元，晚一天的窗口涨幅为 62.08%。两套时点各有 21 个可比窗口跨拆股，已保留全部差异。早期未换算的直接比值表仅供追溯，以本次复核为准。
- MNRO 在 2019 年 1 月 2 日的开盘价为 60.78 与 67.02 美元，两来源最高、最低和收盘价相同。它连续两月都在三张前 20 只榜外。改用另一开盘价的价格差影响分别为 {effects[0]:+.4f}、{effects[1]:+.4f} 个百分点，合计折成月均 {sum(effects)/70:+.5f} 个百分点。争议保留，两端都未擅改。

## 成交能力

按名义本金 10 万美元估算，5,565 个入选席位中有 77 个至少一端的最低换仓量超过全日量的 10%，其中 10 个超过全日量。去重后对应 6 次换仓、5 个证券。53 个席位至少一端缺少可用的成交量或开盘价。日成交量不能证明开盘成交。

[逐月来源](../{Z.name}/逐月盈亏来源.csv) · [逐笔权益](../{R.name}/权益逐股.csv) · [申报原件索引](../{R.name}/申报依据.csv) · [转板证据](../{R.name}/转板报送.csv) · [四期逐股](../{A.name}/四期逐股.csv) · [成交量去重](../{J.name}/超全日量去重.csv) · [换源影响](../{B.name}/单位一致后贡献变化.csv) · [分歧原价](开盘分歧.csv)

全部为开发段 C 级诊断，不构成推荐。2021 年起继续封存。
"""
    (td/'盈利能力关键月份.md').write_text(report)
    return pins,dict(checked=55396,matched=29020,issuer='MNRO',effects_pp=effects,delta_pp=sum(effects)/70,
                      trial_changes=3,verified_methods=0)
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

