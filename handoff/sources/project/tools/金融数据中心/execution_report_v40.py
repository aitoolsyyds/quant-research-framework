"""Explain the liquidity mix without trading a new list."""
from collections import defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory
from html.parser import HTMLParser
from returns_v40 import M,METHODS,guard,check,read,write,now,external_output_lock,sha
from stress_all_v40 import X,rows,save
from liquidity_v40 import OUT as L
from drift_v40 import OUT as D
from venue_dates_v40 import OUT as V
CODE=Path(__file__).resolve()
OUT=X/('交易可行性-'+sha(CODE)[:12])

def verify_inputs():
    pins={}
    for f,h in [(L,'f83f907b44cef3cd7e728e89fe00188033d6f5a9a6ad206f30c82783eb4b69ab'),
                (D,'4649fb7d189296cca42acebb56d6314880a4aa0d08159a33b55ac79cc9e3519f'),
                (V,'cad9f25f83897e33721157c312a4510a7e422aef4d9a0957582bcaf2dec6d9bd')]:
        r=f/'复验.json'
        check(sha(r)==h and all(sha(f/k)==v for k,v in read(r)['files'].items()),str(f))
        pins[str(r)]=h
    return pins

def decompose(td):
    bydate=defaultdict(list)
    for r in rows(L/'逐期分层.csv'):bydate[r['method'],r['scope'],r['d']].append(r)
    check(len(bydate)==6452,'periods')
    details=[]
    agg=defaultdict(list)
    for (m,s,d),items in bydate.items():
        n=sum(int(t['pool_n']) for t in items)
        k=sum(int(t['selected']) for t in items)
        check(k==(20 if s=='top20' else (n+4)//5),'sizes')
        for t in items:
            wp=int(t['pool_n'])/n
            wt=int(t['selected'])/k
            inside=allocation=total=None
            if t['base_part']:
                b=float(t['base_part'])/wp
                inside=float(t['top_part'])-wt*b
                allocation=(wt-wp)*b
                total=float(t['price_diff'])
                check(abs(inside+allocation-total)<1e-11,'attribution')
            else:check(int(t['pool_n'])==int(t['missing_pool']) and not t['price_diff'],'missing')
            details.append(dict(method=m,scope=s,d=d,tier=t['tier'],pool_weight=wp,seat_weight=wt,
                   within_contribution=inside,mix_contribution=allocation,price_contribution=total))
            agg[m,s,t['tier']].append(details[-1])
    save(td/'组内与配置逐期.csv',details)
    sums=[]
    for (m,s,tier),lines in agg.items():
        periods=1508 if m in ('down_r','up_r') else 70
        measures=['within_contribution','mix_contribution','price_contribution']
        sums.append(dict(method=m,scope=s,tier=tier,periods=periods,present=len(lines),
            unpriced=sum(r['price_contribution'] is None for r in lines),
            **{field+'_pp':100*sum(r[field] for r in lines if r[field] is not None)/periods for field in measures}))
    save(td/'组内与配置汇总.csv',sums)
    return {(r['method'],r['scope'],r['tier']):r for r in sums}

def diagnostic(td):
    tier=decompose(td)
    evidence=rows(V/'四时点成交报送.csv')
    filings=rows(V/'申报与锁定时间.csv')
    check(len(evidence)==56 and sum(r['ticker']=='GXXM' and r['stage']=='d' and r['feed']=='FORF' and r['positive']=='True' for r in evidence)==4,'GXXM')
    check(sum(r['ticker']=='GXXM' and r['acc']=='0001493152-19-005281' and r['known_at_lock']=='true' for r in filings)==1,'post dates')
    check(sum(r['ticker']=='HEIIQ' and r['known_at_lock']=='true' for r in filings)==2,'HEI')
    check(sum(r['ticker']=='AGRX' and r['form']=='10-Q' and r['known_at_lock']=='true' for r in filings)==1,'AGRX')
    focus=rows(L/'重点席位.csv')
    [ag]=[r for r in focus if r['ticker']=='AGRX' and r['en']=='2019-10-30' and r['method']=='down_r']
    check(ag['unchanged']=='true' and float(ag['ret'])>3 and float(ag['day_proxy'])<4600,'flat')
    [gx]=[r for r in rows(L/'三股全席位归因.csv') if r['ticker']=='GXXM' and r['method']=='down_r']
    check(gx['seats_n']=='64' and gx['priced']=='50' and abs(float(gx['net_seat_price_pp']))<.0003,'net GXXM')
    table={(r['method'],r['scope'],r['segment']):r for r in rows(D/'分段净贡献区间.csv')}
    def grid(head,body):
        return '<div><table><thead><tr>'+''.join('<th>'+c+'</th>' for c in head.split())+'</tr></thead><tbody>'+''.join(
        '<tr>'+''.join('<td>'+str(y)+'</td>' for y in x)+'</tr>' for x in body)+'</tbody></table></div>'
    def fmt(x):return f'{x:+.3f}'
    def title(m):return METHODS[m]+(' · 月' if m in ['cm','cg','eq'] else ' · 日')
    def span(m,s,seg,fee,mode='stress'):
        r=table[m,s,seg]
        return ' 至 '.join(fmt(float(r[mode+'_'+k+'_'+str(fee)])*100) for k in ['low','high'])
    p="""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>五榜研究 · 成交与费用</title><style>
body{background:#f6f8fa;color:#183447;margin:0;font:16px/1.75 system-ui}main{max-width:1170px;padding:4vw;margin:auto}
header{border-bottom:2px solid #137665}h1{font-size:clamp(24px,4vw,38px);line-height:1.3}h2{font-size:21px;margin-top:1.7em}
div{overflow:auto}table{white-space:nowrap;border-collapse:collapse;width:100%;background:white;font:15px/1.6 system-ui;font-variant-numeric:tabular-nums}
td,th{text-align:right;padding:10px;border-bottom:1px solid #dbe4ea}th{background:#deefec}th:first-child,td:first-child{text-align:left}
a,small,strong{color:#076659}p{max-width:56em}a{margin-right:1em;display:inline-block}@media print{table{font-size:10px}td,th{padding:4px}}</style>
<main><header><small>量化研究　/　V4.0　/　2015–2020 开发段　/　C 级诊断</small>
<h1>换手和成交额如何影响五种选股方法？</h1>
<p>原定前 20 只中，反转的领先幅度很小，且主要来自成交额较低的股票。长线扩大到前 20% 后，毛利与等权组合的优势来源不同。<strong>五项均未通过独立有效性验证。</strong></p></header>
<h2>持仓涨跌后，重新等权要花多少成本？</h2>
<p>每次调仓前，先把上一期各股的价格变化和可计分红折入持仓权重，再与本期等权名单比较。选股组和同期可评分池都计买卖费用。下表是扣费后两侧已知贡献的每期平均差，单位为百分点，长线 70 个月、短线 1,508 天。</p>
<p>有缺口时，用区间表示可能的换手费用。前两列假设未核头寸合计期末价值不超过其期初价值的两倍。最后一列取消该上限。<strong>区间只涵盖费用变化，不含缺失收益的影响，也不是置信区间。</strong>原始权重、分母和未核事项都保留。</p>"""
    for s in ['top20','fifth']:
        p+='<h3>'+('原定前 20 只' if s=='top20' else '事后探索，排名前 20%')+'</h3>'
        p+=grid('方法 单边0.25% 单边0.50% 单边0.50%·不限上界',
              [[title(m),span(m,s,'全段',25),span(m,s,'全段',50),span(m,s,'全段',50,'open')] for m in METHODS])
    p+='<p>假设未知价值有上限时，毛利／总资产前 20% 在单边 0.50% 下前半段为 '+span('cg','fifth','前半',50)+'，后半段为 '+span('cg','fifth','后半',50)+' 个百分点。取消上限后，全段差额可跨零。缺失权益、买卖价差和开盘冲击仍需核验。</p>'
    p+='<h2>已知价格差有多少来自低成交额股票？</h2><p>沿用此前每席 5,000 美元对应日成交额 1% 的压力示例。以锁定时最近 20 个交易日的收盘价乘成交量均值分组，低于 50 万美元计入较低组。缺历史的单列。没有按成交额换股。以下为未计分红、费用的贡献差，单位为百分点。</p>'
    p+=grid('方法 取样 较低组 较高组 未知 较低组内选股 较高组内选股',
       [[title(m),'前20只' if s=='top20' else '前20%',
         *[fmt(tier[m,s,t]['price_contribution_pp']) if (m,s,t) in tier else '无' for t in ['low','higher','unknown']],
         *[fmt(tier[m,s,t]['within_contribution_pp']) for t in ['low','higher']]]
         for m in METHODS for s in ['top20','fifth']])
    p+='<p>前 3 列由同池各组按原始权重贡献，末两列单独比较同一成交额组内的股票，再乘原选股组权重。两者的差异来自各组配置比例。日成交额不能证明开盘可成交。</p>'
    p+='<h2>原榜中三只值得复核的股票</h2>'
    p+='<p><strong>GXXM</strong>　5 个大涨席位中有 4 个信号日、10 个进出端点查到同代码场外正量报送。载明 OTCQB 的年报仅在最后一次锁定前已受理。全部 64 个反转席位有 50 个价格可计，涨跌合计只贡献约 −0.0002 个百分点。交易场所仍待核。</p>'
    p+='<p><strong>HEIIQ</strong>　HEI 在 2007 年已提交自愿退出挂牌的文件。缺少证明 2015 年重新符合条件的证据，不能根据当前主档直接认定资格。</p>'
    p+=f'<p><strong>AGRX</strong>　季报支持当时的 Nasdaq 上市线索。2019 年 10 月 30 日开高低收相同且等于前收，全天成交额代理值仅 {float(ag["day_proxy"]):,.0f} 美元，次日开盘变动 {100*float(ag["ret"]):+.1f}%。单个席位贡献 {float(ag["weighted_pp"]):+.3f} 个百分点。未确认开盘能成交，也未将其判定为停牌。</p>'
    p+='<h2>核查文件</h2><a href="组内与配置逐期.csv">组内与配置逐期</a><a href="组内与配置汇总.csv">组内与配置汇总</a>'
    for directory,names in [(L,['成交额归因','三股全席位归因','重点席位']),(V,['四时点成交报送','申报与锁定时间']),(D,['逐期权重漂移','分段净贡献区间'])]:
        p+=''.join(f'<a href="../{directory.name}/{n}.csv">{n}</a>' for n in names)
    (td/'成交与费用.html').write_text(p+'</main></html>')

class Audit(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links=[]
        self.widths=[]
    def handle_starttag(self,k,a):
        if k=='a':self.links.append(dict(a)['href'])
        if k=='tr':self.widths.append(0)
        if k in ['th','td']:self.widths[-1]+=1

if __name__=='__main__':
    guard(OUT)
    with external_output_lock(M/'V4.0.lock'):
        pins=verify_inputs()
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                diagnostic(td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,grade='C',formal=False,
                    files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(pins==doc['pins'] and all(sha(OUT/f)==h for f,h in doc['files'].items()),'readback')
        audit=Audit()
        audit.feed((OUT/'成交与费用.html').read_text())
        audit.close()
        check(audit.widths==[4]*12+[7]*11 and len(audit.links)==9 and all((OUT/f).is_file() for f in audit.links),'table')
        print(OUT,sha(OUT/'复验.json'))

