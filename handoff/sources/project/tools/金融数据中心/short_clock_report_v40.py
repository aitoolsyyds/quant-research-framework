"""Short-window decision report, paired clocks, yearly diagnosis and independence evidence."""
from pathlib import Path
from tempfile import TemporaryDirectory
from statistics import fmean
from collections import defaultdict
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,METHODS
from gp_months_v40 import X,bind,rows,save
from short_verify_v40 import OUT as V
from short_reprice_v40 import OUT as N
from sample_contact_v40 import OUT as C
from short_pair_v40 import OUT as S
from open_jump_v40 import OUT as O
CODE=Path(__file__).resolve()
OUT=X/('短线换价与独立性-'+sha(CODE)[:12])
NOTE='开发段C级已知贡献，时点、费用和涨幅集中度分别检验。未获得独立有效性、真实开盘成交或推荐资格。'
def run(db,td):
    pins={}
    bind(pins,S,'7bc4ef4855a4b5f3d89b8aef06c017c6059506349e24662c92a273abfb891a18','拆并股及大差异.csv')
    bind(pins,V,'88833461a6cd5886af9617ac6d4d0b7d18d7df6e2afd2563168d9c0a0073122e','六次大涨与换价.csv','期间对照.csv','up_r持有期影响.csv','down_r持有期影响.csv')
    bind(pins,N,'4b3ed97984e9a4c03919463fc62d8eda893cf91a1e5523e816368f95b5a78d9f','短线费用情景.csv','重算逐日.csv')
    bind(pins,C,'74e21463add688b0ac9dc0ca2c0be3133439a999ee317769f0de40d9158b525d','五榜独立性资格.csv','长线月份接触.csv','验证条件.json')
    bind(pins,O,'0f01c855afe21e1f57c8d9b1062324c67a6f2c0d87f8c0b6bfe1b8d244a1c126','大涨席位-0.parquet','大涨席位-1.parquet')
    bind(pins,S,'7bc4ef4855a4b5f3d89b8aef06c017c6059506349e24662c92a273abfb891a18','短线同码两端.parquet')
    db.read_parquet(str(S/'短线同码两端.parquet')).create_view('pairs')
    db.read_parquet([str(O/f'大涨席位-{t}.parquet') for t in [0,1]]).create_view('jumps')
    q=db.execute
    check(q("""select countif((r>=.5)<>(r+delta>=.5)) from pairs where down_r<=20""").fetchone()==(0,),'jump set')
    q("""create temp table details as select p.t,p.d,p.ticker,p.sid,p.dt1,p.dt2,p.down_r,p.r,p.delta,p.flag,
         p.r+coalesce(p.delta,0) scenario,5*scenario/if(year(p.d)=2020,249,1258) pp,
         j.buy_min,j.sell_min,j.buy_adv,j.sell_adv,j.peak_adv,j.peak_day,j.unknown_adv
       from pairs p join jumps j on p.d=j.d and p.t=j.delay and p.sid=j.sid and p.ticker=j.ticker
         and p.dt1=j.buy_dt and p.dt2=j.sell_dt and p.down_r=j.pos and abs(p.r-j.px)<1e-10
       where p.down_r<=20 and p.r>=.5 and j.method='down_r' and j.scope='top20'""")
    check(q('select count(*),count(distinct (d,t,sid)) from details').fetchone()==(170,170),'all jump seats')
    q("copy (select * from details order by t,d,sid) to ? (format csv,header)",[str(td/'反转大涨与原成交压力.csv')])
    def interval(r,pre='other25_pp_'):
        return ' 至 '.join(format(float(r[pre+b]),'+.5f') for b in ['lo','hi'])
    tests=rows(N/'短线费用情景.csv')
    cond={(x['method'],x['scope'],x['shift'],x['segment']):x for x in tests if x['baseline']=='both'}
    periods=defaultdict(list)
    for x in rows(N/'重算逐日.csv'):
        for tag in ('all','first' if int(x['seq'])<=753 else 'last',x['d'][:4]):
            periods[x['method'],x['scope'],x['shift'],tag].append(x)
    result=[]
    for (m,s,t,tag),g in sorted(periods.items()):
        r=dict(method=m,scope=s,shift=t,segment=tag,days=len(g),matched=sum(int(x['compare']) for x in g),
               selected=sum(int(x['k']) for x in g),price_unknown=sum(int(x['k'])-int(x['price_known']) for x in g))
        for side,opposite in [('lo','hi'),('hi','lo')]:
            def charge(x,name,b):
                val=float(x[name+'_'+b])
                terminal=int(x['seq']=='1507')
                sales=(val-terminal-int(x['seq']=='1'))/2
                return val*.25+(sales*float(x['ppm_'+b])+terminal*float(x['ppm_exit']))/10000
            v=[float(x['px'])+float(x['cash'])+float(x['change'])-charge(x,'top',opposite)+charge(x,'pool',side) for x in g]
            r['net_'+side]=fmean(v)
            if tag in ('all','first','last'):
                check(abs(r['net_'+side]-float(cond[m,s,t,tag]['other25_pp_'+side]))<1e-10,'expense')
        result.append(r)
    check(len(result)==72,'report scope')
    save(td/'逐年及分段.csv',result)
    md=['# 换一套开盘价，短线判断有变化吗？','',
        '**追涨仍落后。反转的优势很依赖交易时间和少数几次大涨。** 现有证据不能支持实际推荐。','',
        '2015–2020 年，沿用冻结的 Nasdaq 历史研究池。原时点对应信号锁定后首个开盘，晚一天则顺延一个交易日。两者都持有到下一交易日开盘。原有 1,508 天中，最后一天延迟后跨段，因此比较共同的 1,507 天。','',
        '表中为选股组相对同池等权的日均已知贡献差，单位为百分点。两边单边按 0.25% 另估卖出费。双倍情景同时加倍两种费用。区间仅反映换手估费的不确定性，未核头寸期末价值按期初两倍限制只用于估费。实际费用、未核权益和缺价可能改变结果。','',
        '|选法|开盘|第二来源可比席位|原报价|换价并重算换手|换价后双倍费用|','|---|---|---:|---:|---:|---:|']
    for s in ('top20','fifth'):
        for m in ('up_r','down_r'):
            for t in ('0','1'):
                r=cond[m,s,t,'all']
                label=METHODS[m]+('20只' if s=='top20' else '前20%（探索）')
                tm='原时点' if t=='0' else '晚一天'
                md.append(f"|{label}|{tm}|{int(r['compare']):,} / {int(r['k']):,}|{interval(r,'orig_other25_pp_')}|{interval(r)}|{interval(r,'doubled_pp_')}|")
    def by_era(t):
        a=sorted((v for v in result if v['shift']==t and v['scope']=='top20' and v['method']=='down_r' and v['segment'].isdigit()),key=lambda x:x['segment'])
        check([x['segment'] for x in a]==list(map(str,range(2015,2021))),'year ranges')
        sub=a[:-1]
        k=sum(x['days'] for x in sub)
        check(k==1258 and a[-1]['days']==249,'days')
        val={key:sum(x[key]*x['days'] for x in sub)/k for key in ['net_lo','net_hi']}
        return interval(val,'net_'),interval(a[-1],'net_')
    original,delay=by_era('0'),by_era('1')
    jump_rows=[]
    for t in [0,1]:
        a=q("""select count(*),count(delta),countif(peak_adv>.01),countif(peak_adv>.1),countif(peak_day>.1),
               fsum(pp),fsum(pp) filter(peak_adv>.01),countif(unknown_adv) from details where t=? and year(d)=2020""",[t]).fetchone()
        check(a[-1]==0 and a[0]==18-t,'2020 pressure')
        net=next(x for x in result if x['scope']=='top20' and x['method']=='down_r' and x['shift']==str(t) and x['segment']=='2020')
        jump_rows.append(dict(t=t,count=a[0],matches=a[1],adv1=a[2],adv10=a[3],day10=a[4],jump=a[5],pressure=a[6],
             **{f'{label}_{b}':net['net_'+b]-amt for label,amt in [('rest',a[5]),('rest_pressure',a[6])] for b in ['lo','hi']}))
    save(td/'2020反转归因.csv',jump_rows)
    a,b=[cond['down_r','top20','0',k] for k in ['first','last']]
    md+=['','## 反转的优势是否稳定？','',
        f'原时点换价后，前 753 天为 {interval(a)}，后 754 天为 {interval(b)}。前后两段方向相反。','',
        '|反转前 20 只|2015–2019 年，1,258 天|2020 年，249 天|','|---|---:|---:|',
        f'|原时点|{original[0]}|{original[1]}|',f'|晚一天|{delay[0]}|{delay[1]}|','',
        '按信号日期拆分同一条记录，保留跨年换手和原有费用。2020 年的日均已知差明显较高，推迟一天后大幅缩小。这里用于解释结果集中在哪些年份，没有另选研究期限。','',
        '### 2020 年的反转优势来自哪里？','',
        '下表单列选股端原涨幅至少 50% 的席位。压力沿用原报价下 10 万美元名义本金的最低换仓金额，买卖任一端超过此前 20 个交易日日均成交额的 1% 即计入。这些席位只用于事后归因，实际开盘数量仍未知。','',
        '|时点|大涨席位|有可比行情|超过 1%|只单列超 1% 的大涨后|单列全部大涨后|','|---|---:|---:|---:|---:|---:|',
        *[f"|{lab}|{v['count']}|{v['matches']}|{v['adv1']}|{interval(v,'rest_pressure_')}|{interval(v,'rest_')}|" for lab,v in zip(['原时点','晚一天'],jump_rows)],'',
        '原时点只单列成交压力较大的六个席位后仍为正，单列全部十八个后转负。仅凭日成交额难以解释全部差异。详见[逐席依据](反转大涨与原成交压力.csv)和[2020 年归因](2020反转归因.csv)。','',
        '### 六年合在一起看','',
        '固定原名单和换价后的费用，把原时点最大几笔上涨的选股端贡献单独列出。对照与分母保持原样。','',
        '|单列的席位|其余日均已知贡献差，百分点|','|---|---:|']
    for r,lab in zip(rows(V/'六次大涨与换价.csv'),['无','六笔中缺第二来源的五笔','六笔全部']):
        md.append(f"|{lab}|{interval(r,'')}|")
    md+=['','只单列五笔时，换价前区间略跨零，换价后下限仅略高于零。单列六笔后两种情景均落后。此为事后贡献拆分，未按事后涨幅剔除股票或生成新策略。','',
        '## 行情差异和独立验证','',
        '两种时点各保留 2,460,539 个股票观察窗口。原时点可比 1,290,065 个，晚一天可比 1,288,558 个。只在原价可用、同码两日价量可比且未遇已登记拆并股时，替换价格涨跌幅。现金项沿用原值，其余保留原价或原缺口。同代码及全天成交量不能证明证券连续性或能在开盘成交。','',
        '原反转榜最大一笔差异是 TNDM，2017 年 9 月 14 日至 15 日的价格变化相差约 11.25 个百分点，对全段日均差影响约 +0.00037 个百分点。RAND 的两套报价单位不同，单端拆解会虚增影响。旧版 4fa30aa15b36 单端表停用，以同一来源两端比值和 424518f44178 持有期表为准。','',
        '2021–2023 年的 34 个长线段内信号月都在旧长线开发面板，33 个月用于三榜共同汇总，例外是 2022 年 6 月。旧方案持有 20 个交易日，和现行月初至月初有区别。该段不能直接认定独立。旧长线材料无法证明短线是否独立。只核样本元数据与日历，未提取后续收益值。','',
        '若无独立历史，按原预注册，在独立性和封存凭证齐备后，从首个完整周期起分别累计 24 个月或 504 个交易日，到期只检验一次。尚未启动。','',
        f'[逐年和前后半段](逐年及分段.csv) · [逐日费用](../{N.name}/重算逐日.csv) · [反转持有期](../{V.name}/down_r持有期影响.csv) · [追涨持有期](../{V.name}/up_r持有期影响.csv) · [长线月份接触](../{C.name}/长线月份接触.csv) · [五榜独立性](../{C.name}/五榜独立性资格.csv)']
    (td/'短线开盘价复核.md').write_text('\n'.join(md)+'\n')
    return pins,dict(days=1507,windows=4921078,fee_cells=read(V/'复验.json')['stats']['daily'],slices=len(result),independently_validated_methods=0)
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

