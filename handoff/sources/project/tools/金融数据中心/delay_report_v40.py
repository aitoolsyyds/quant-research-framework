"""Common-key timing diagnostics after the halted-close overlay."""
from pathlib import Path
from tempfile import TemporaryDirectory
import csv, math
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,METHODS
from delay_events_v40 import OUT as E,COMP,BASE,Y,X
CODE=Path(__file__).resolve()
OUT=X/('五榜延迟诊断-'+sha(CODE)[:12])
NOTE='2015–2020 开发段。只比较同一信号下的已知贡献。缺价保留权重，费用上下限不覆盖未知收益。'
def run(db,td):
    receipt=E/'复验.json'
    pins={str(receipt):'628b3a7443d4edaae06d43b678b0173ee0ae1eb1fa9108c3e91af177e5d4264b'}
    pins.update(read(receipt)['pins'])
    for path,h in pins.items():
        check(sha(Path(path))==h,path)
    for f in [BASE,Y,COMP,E]:
        rec=read(f/'复验.json')
        check(rec['grade']=='C' and rec['formal'] is False and
              all(sha(f/n)==v for n,v in rec['files'].items()),f.name)
    q=db.execute
    for name,p in [('c',E/'收盘核查后逐期.csv'),('t',COMP/'逐期延迟贡献.csv'),
                   ('m',COMP/'延迟对照.csv')]:
        db.read_csv(str(p)).create_view(name)
    check(q("""select count(*),count(distinct (method,scope,d)),countif(t.d is null),
        countif(t.d is null and (seq<>1508 or total<>1508)),countif(abs(t.orig-c.orig)>1e-10)
        from c full join t using(method,scope,d)""").fetchone()==(6452,6452,4,0,0),'paired keys')
    q("""create temp table three as
        select method,scope,bps,count(*) periods,
        avg(c.orig-bps/10000.*c.orig_high)*100 orig_lo,avg(c.orig-bps/10000.*c.orig_low)*100 orig_hi,
        avg(c.revised_gross-bps/10000.*(c.sel_hi-c.base_lo))*100 close_lo,
        avg(c.revised_gross-bps/10000.*(c.sel_lo-c.base_hi))*100 close_hi,
        avg(t.delayed-bps/10000.*(s_hi-b_lo))*100 delay_lo,
        avg(t.delayed-bps/10000.*(s_lo-b_hi))*100 delay_hi,
        avg(c.revised_gross-c.before_halt)*100 halt_change_pp,
        sum(t.lost_top) lost_top, countif(t.miss=0) price_full,
        avg(t.lost_top*(1./k-1./n))*100 new_selected_exposure_pp,
        avg(t.miss_top*(1./k-1./n))*100 missing_selected_pp,
        avg((t.miss-t.miss_top)*1./n)*100 missing_others_pp
        from c join t using(method,scope,d) cross join (values (0),(5),(10),(25),(50)) b(bps)
        group by 1,2,3""")
    check(q("""select count(*),countif((a.periods=m.periods and a.lost_top=m.new_gaps_top and
        a.price_full=m.complete and abs(a.orig_lo-m.orig_lo)<1e-10 and abs(a.orig_hi-m.orig_hi)<1e-10
        and abs(a.delay_lo-m.delay_lo)<1e-10 and abs(a.delay_hi-m.delay_hi)<1e-10
        and a.close_lo<=a.close_hi+1e-10 and abs(a.missing_selected_pp+a.missing_others_pp-m.unresolved_pct)<1e-9)
        is not true) from three a join m using(method,scope,bps) where m.segment='all'""").fetchone()==(50,0),'comparison')
    file=td/'同日三时点.csv'
    q('copy (select * from three order by all) to ? (format csv,header)',[str(file)])
    rows={(r['method'],r['scope'],int(r['bps'])):r for r in csv.DictReader(file.open())}
    def band(row,prefix):
        return ' 至 '.join(f"{float(row[prefix+'_'+end]):+.3f}" for end in ['lo','hi'])
    def table(scope,fee):
        lines=['| 方法 | 原定开盘 | 改用当日收盘 | 晚一天开盘 | 新增缺价席位 |',
               '|---|---:|---:|---:|---:|']
        for key,name in METHODS.items():
            r=rows[key,scope,fee]
            lines.append('| '+' | '.join([name]+[band(r,p) for p in ['orig','close','delay']]+[r['lost_top']])+' |')
        return '\n'.join(lines)
    short=rows['down_r','top20',25]
    gp=rows['cg','fifth',50]
    exp=float(gp['new_selected_exposure_pp'])
    missing=float(gp['missing_selected_pp'])+float(gp['missing_others_pp'])
    critical=100*float(gp['delay_lo'])/missing
    check(all(float(rows[k,'top20',50][p+'_hi'])<0 for k in METHODS for p in ['orig','close','delay'])
        and float(short['delay_lo'])<0<float(short['delay_hi']) and exp<float(gp['delay_lo']),'summary')
    wide=q("""select wide_lo,wide_hi from m where segment='all' and bps=50 and method='cg' and scope='fifth'""").fetchone()
    text=f"""# 交易时间改变后，五种选法还领先吗？

2015–2020 年开发段 · C 级研究 · 未独立验证

**原定前 20 只在单边费用 0.50% 时，三个时点的已知贡献都落后于同池。** 若买卖各按 0.25%，短线反转的日均已知优势从 {band(short,'orig')} 个百分点降至收盘时的 {band(short,'close')}，再晚一个交易日为 {band(short,'delay')}，正负已难判断。

保持原名单、原分母和持有期限，买入和卖出一起平移。长线每月、短线每日与同一可评分池等权比较。只取三种时点都有观察窗口的 70 个月、1,507 个交易日。短线最后一期平移会进入封存期，原始 1,508 期另存。

## 原定每期 20 只

下表均为单边费用 0.50% 的压力情景，单位为每期平均百分点。正数表示选股侧已知贡献更高。最后一列只统计晚一天后新增的未核价格席位。

{table('top20',50)}

## 事后探索的前 20%

{table('fifth',50)}

盈利能力组值得优先复核。晚一天后，新增 9 个未核席位，ONVI 7 个和 MGCD 1 个涉及零成交量，CDTI 1 个涉及退市。只看这 9 个席位，若它们全部损失本金，保持其他贡献与费用假设不变，月均差会减少 {exp:.4f} 个百分点。此压力情景没有填入实际数据。

**真正可能改变结论的是全部缺价的相对权重。** 仅 {gp['price_full']} 个月两侧价格齐全。按原权重，入选股缺价的平均相对权重为 {float(gp['missing_selected_pp']):.3f}%，其余股票缺价为 {float(gp['missing_others_pp']):.3f}%。假设前者都跌、后者都涨，相同幅度约 {critical:.2f}% 即可抵消已知差的下端。这个临界值只衡量敏感性，未预估缺价股票的真实表现。

## 结果的适用范围

- 已知价格变化加可核算的分红情景，扣除双方按实际权重变化估算的费用。未核收益保留原权重。区间只覆盖换手费用的不确定性。仅估算换手时将未核持仓期末总值限制在其期初的两倍内。取消该限制，延迟后的盈利能力前 20% 变为每月 {wide[0]:+.3f} 至 {wide[1]:+.3f} 个百分点。
- [Nasdaq 公告](https://ir.nasdaq.com/news-releases/news-release-details/nasdaq-halts-longfin-corp)记录 LFIN 在 2018 年 4 月 6 日美东时间 10:01:38 停牌。28.189 美元是停牌前最后成交价。移除该收盘成交假设、保留原价和未核权重后，反转前 20 只的日均已知费前贡献差变动 {float(short['halt_change_pp']):+.5f} 个百分点。原开盘不变。公告网页已核，直接存档返回 HTTP 403，另保留了公司申报文件。
- 原始行情和报送记录不能证明实际成交。选股资格、权益和退市结算尚未全核，独立期未打开。前 20% 仅供探索，原定前 20 只不变。

[五档费用与缺价权重](同日三时点.csv) · [按年与前后半段](../{COMP.name}/延迟对照.csv) · [停牌修正后逐期](../{E.name}/收盘核查后逐期.csv) · [专项缺口](../{E.name}/延迟新增缺口专项.csv) · [来源](../{E.name}/事件依据.json)
"""
    (td/'五榜延迟诊断.md').write_text(text)
    return pins,dict(paired=6448,short=1507,long=70,rows=len(rows),added_loss_pp=exp,adverse_move_pct=critical)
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

