"""Read verified development outputs only. Publish no eligibility or order."""
from pathlib import Path
from tempfile import TemporaryDirectory
from html.parser import HTMLParser
from returns_v40 import M,METHODS,guard,check,read,sha,now,write,external_output_lock
from breadth_v40 import rows,X
from rank_signal_v40 import OUT as R
from jump_volume_v40 import OUT as J
from stress_all_v40 import OUT as S,save

CODE=Path(__file__).resolve()
OUT=X/('五榜成本与排序-'+sha(CODE)[:12])
def checked():
    pins={}
    for f,h in [(S,'b5a6f63cca05022b6da04ed48abffbcbc36620ba517c507a13e55010bf2f4b93'),
                (J,'2b3aa7bafb76edaf3c302d7608573c3590e579e0b21ecdeeacdd9e38f2b8075b'),
                (R,'d339d7c711bba17a3c9af25078598cb971e477b70258b3fe8d1b4d1fe638a3af')]:
        p=f/'复验.json'
        check(sha(p)==h,p)
        doc=read(p)
        check(doc['formal'] is False and all(sha(f/k)==v for k,v in doc['files'].items()),'input')
        pins[str(p)]=h
    return pins

def report(td):
    costs=rows(S/'分段压力.csv')
    full={(r['method'],r['scope'],r['segment']):r for r in costs}
    data={(r['method'],r['segment']):r for r in rows(R/'分段秩相关.csv')}
    vol={r['group']:r for r in read(J/'复验.json')['groups']}
    check(len(full)==90 and len(data)==45 and vol['both']['n']==58,'coverage')
    all_costs=[]
    for key,r in full.items():
        points={}
        for rate in [0,5,10,25,50]:
            y=float(r['gross'])-(float(r['turn'])-float(r['base_turn']))*rate/10000
            if rate in (25,50):check(abs(y-float(r['net'+str(rate)]))<1e-11,'rate')
            points['diff_pp_'+str(rate)+'bp']=100*y
        all_costs.append(dict(method=key[0],scope=key[1],segment=key[2],**points))
    save(td/'五档费用.csv',all_costs)
    def f(v):return f'{100*float(v):+.3f}'
    def label(k):return METHODS[k]+(' · 月' if k in ('cm','cg','eq') else ' · 日')
    def table(cols,body):
        return '<div><table><thead><tr>'+''.join('<th>'+v+'</th>' for v in cols.split())+'</tr></thead><tbody>'+''.join(
         '<tr>'+''.join('<td>'+str(v)+'</td>' for v in row)+'</tr>' for row in body)+'</tbody></table></div>'
    def grid(scope):
        return table('方法 价格差 加分红 费用0.25% 费用0.50% 高费前半 高费后半 高费领先年份',
          [[label(k),*[f(z[t]) for t in ['price_diff','gross','net25','net50']],
            *[f(full[k,scope,s]['net50']) for s in ['前半','后半']],
            str(sum(float(full[k,scope,str(y)]['net50'])>0 for y in range(2015,2021)))+'/6']
            for k in METHODS for z in [full[k,scope,'全段']]])
    page="""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>五榜研究 · 成本和排名</title><style>
body{font:16px/1.75 system-ui;color:#162f41;background:#f6f8fa;margin:0}main{max-width:1100px;padding:4vw;margin:auto}
h1{font-size:clamp(23px,4vw,37px);line-height:1.3}h2{margin-top:1.7em;font-size:21px}header{border-bottom:2px solid #167665}
a,small,strong{color:#07665a}p{max-width:57em}div{overflow:auto}table{background:white;width:100%;border-collapse:collapse;white-space:nowrap;font-size:15px;font-variant-numeric:tabular-nums}
th,td{padding:10px;text-align:right;border-bottom:1px solid #dae2ea}th{background:#dfeeea}th:first-child,td:first-child{text-align:left}a{display:inline-block;margin-right:1em}
@media print{table{font-size:10px}th,td{padding:4px}}</style><main>
<header><small>量化研究　/　V4.0　/　2015–2020 开发段　/　C 级诊断</small>
<h1>分数靠前的股票能否抵消费用？</h1>
<p>固定选前 20 只时，只有短线反转在单边费用 0.25% 情景中领先同池。把费用提高到 0.50%，五种方法都落后。<strong>目前没有一种方法通过独立有效性验证。</strong></p></header>
<h2>原定规则，每期前 20 只</h2><p>长线 70 个月，短线 1,508 日。每期计算所选组与同池的已知贡献差，再按期等权平均。单位为百分点。正数表示已知部分领先。高费指单边 0.50%，两半分别为 35 个月或 754 日。</p>"""
    page+=grid('top20')
    page+='<p>价格差只含拆股调整后的开盘价变化。分红情景假设除息日收盘再投资，退出日只计现金。买入、卖出分别计费，选股组和对照都按等权名单变化计费，含首尾进出。未核权重漂移、点差、冲击和实际可成交数量。</p>'
    page+='<h2>事后探索，每期排名前 20%</h2><p>按冻结名次取人数向上取整。毛利／总资产在高费情景下两半均领先，但只有 4 个年份领先。这项探索使用了已经看过的样本，不能用来改写原定规则的结论。</p>'+grid('fifth')
    page+='<h2>缺价会让结论改变吗？</h2><p>在 0.25% 费用情景上，假设缺价席位都向不利方向变化 10%。持有和同池的重叠部分先相抵，再对差额施压。此情景用于衡量敏感度，未填入实际价格，也没有为真实损失设定上限。</p>'
    page+=table('方法 前20只·压力前 前20只·压力后 前20%·压力前 前20%·压力后',
       [[label(k),*[f(full[k,s,'全段'][v]) for s in ('top20','fifth') for v in ('net25','price_stress_10')]] for k in METHODS])
    page+='<p>64,520 个入榜席位中仍有 408 个价格缺口。两侧价格齐全的仅 3 个月、4 个交易日。现金分红情景另有 109 条同池记录无法完整计入，可能与价格缺口重叠。并购、退市结算和未核分红均未作真实到账处理。</p>'
    page+='<h2>全榜分数与涨跌是否同向？</h2><p>每期将分数高低和随后价格涨跌排成两列，计算斯皮尔曼秩相关，并列取平均名次。接近零表示排序关系弱。只用有价配对，保留未配对数量。正相关期数与前 20 只跑赢的期数含义不同。</p>'
    page+=table('方法 平均相关 前半 后半 正相关期数 可配对数 应有数',
       [[label(k),*[format(float(data[k,s]['mean_ic']),'+.4f') for s in ['全段','前半','后半']],
         r['positive_periods']+'/'+r['periods'],f"{int(r['priced']):,}",f"{int(r['total']):,}"] for k in METHODS for r in [data[k,'全段']]])
    page+='<h2>反转榜的 65 个大涨席位</h2><p>这些席位涨幅至少 50%，缺少第二来源的同代码开盘参照。已核查 117 个交易日的 FINRA 文件。58 席两端都有同代码正量报送，7 席至少一端未找到正量报送。报送不能证明身份连续或能按开盘价成交，未找到也不能推出停牌。</p>'
    page+='<p>假设每席 5,000 美元，以锁定时此前 20 个交易日平均成交额的 1% 作粗略参照，35 席低于该金额，29 席达到，1 席资料不足。这是流动性压力示例，未替代真实开盘成交明细。2021 年起的收益继续封存。</p>'
    page+='<h2>复算材料</h2><a href="五档费用.csv">五档费用</a>'
    for directory,names in [(S,['逐期压力','分段压力']),(R,['逐期秩相关','分段秩相关']),(J,['逐股成交线索'])]:
        page+=''.join(f'<a href="../{directory.name}/{n}.csv">{n}</a>' for n in names)
    (td/'五榜成本与排序.html').write_text(page+'</main></html>')

class Audit(HTMLParser):
    def __init__(self):
        super().__init__()
        self.columns=[]
        self.links=[]
    def handle_starttag(self,k,a):
        if k=='tr':self.columns.append(0)
        if k in ['td','th']:self.columns[-1]+=1
        if k=='a':self.links.append(dict(a)['href'])

if __name__=='__main__':
    guard(OUT)
    with external_output_lock(M/'V4.0.lock'):
        pins=checked()
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as t:
                td=Path(t)
                report(td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,grade='C',formal=False,files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(pins==doc['pins'] and all(sha(OUT/f)==v for f,v in doc['files'].items()),'readback')
        audit=Audit()
        audit.feed((OUT/'五榜成本与排序.html').read_text())
        audit.close()
        check(audit.columns==[8]*12+[5]*6+[7]*6 and len(audit.links)==6 and all((OUT/f).is_file() for f in audit.links),'display')
        print(OUT,sha(OUT/'复验.json'))

