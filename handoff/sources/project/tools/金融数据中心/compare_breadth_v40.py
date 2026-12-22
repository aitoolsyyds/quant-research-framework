"""Compare the unchanged primary list with exploratory fifths. No model selection."""
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import defaultdict
from statistics import mean
import csv
from returns_v40 import check,guard,M,sha,write,now,read,external_output_lock,METHODS
from breadth_v40 import X, E, DEST as B,rows

CODE=Path(__file__).resolve()
DEST=X/('排名与收益-'+sha(CODE)[:12])
def build(td):
    pins={}
    for p,h in [(E,'62708c2e3de3db7d2a77da623fd8fbc4cdde8b965b0ac7e209d68a7da6c5f75b'),
                (B,'0cc5e79fbd8f3899fd8f1e59b45d5a7d9de1da72707d64b1f9d4c2f39cde9a21')]:
        file=p/'复验.json'
        check(sha(file)==h and all(sha(p/name)==v for name,v in read(file)['files'].items()),'input')
        pins[str(file)]=h
    source=X/'运行回执.json'
    check(sha(source)=='29cf0a5622d2e8a062cb635c65389a80d3b51a2c647319e54b97879e607db1dc' and
          sha(X/'逐期对照.csv')==read(source)['files']['逐期对照.csv'],'periods')
    pins[str(source)]=sha(source)
    groups=defaultdict(dict)
    for r in rows(B/'逐期五组.csv'):
        groups[r['method'],r['d']][int(r['bucket'])]=r
    periods={(r['method'],r['d']):r for r in rows(E/'逐期核对.csv')}
    segments=defaultdict(list)
    for r in rows(X/'逐期对照.csv'):
        k,d=r['method'],r['d']
        top=periods[k,d]
        cells=groups[k,d]
        n=int(top['base_n'])
        a=int(cells[1]['expected'])
        check(sum(int(y['expected']) for y in cells.values())==n and a>20,'buckets')
        pool=sum(float(y['contribution'])*int(y['expected']) for y in cells.values())/n
        check(abs(pool-float(r['base_part'])-float(top['base_sic_c'] or 0))<1e-12,'pool')
        first=float(cells[1]['contribution'])
        last=float(cells[5]['contribution'])
        score=float(r['top_part'])+float(top['seat_sic_c'] or 0)
        rest=(a*first-20*score)/(a-20)
        covered=int(top['priced'])+int(top['seat_sic'])
        known=int(cells[1]['priced'])
        check(0<known-covered<=a-20 and abs(score-pool-float(top['contribution_diff'])-float(top['sic_delta']))<1e-10,'top20')
        for s in ['全段',d[:4],'前半' if int(r['seq'])*2<=int(r['periods_n']) else '后半']:
            segments[k,s].append((score,pool,score-pool,first-pool,rest-pool,first-last,covered/20,
              known/a,(known-covered)/(a-20),(int(top['covered'])+int(top['base_sic']))/n, (a-known)/a+1-(int(top['covered'])+int(top['base_sic']))/n))
    stats={}
    with (td/'固定榜与分组对照.csv').open('w',newline='') as f:
        w=csv.writer(f)
        w.writerow('method segment periods top20_pp pool_pp top20_diff_pp first_fifth_diff_pp rest_of_first_diff_pp first_last_pp top20_pct first_pct rest_pct pool_pct first_pool_gap_sum_pp'.split())
        for key,values in segments.items():
            v=[100*mean(col) for col in zip(*values)]
            stats[key]=v
            w.writerow([*key,len(values),*v])
    check(len(stats)==45,'all segments')
    return pins,stats

def html(td,data):
    def fmt(v):return f'{v:+.3f}'
    def table(head,body):
        return '<div><table><thead><tr>'+''.join('<th>'+v+'</th>' for v in head.split())+'</tr></thead><tbody>'+''.join(
            '<tr>'+''.join('<td>'+str(v)+'</td>' for v in r)+'</tr>' for r in body)+'</tbody></table></div>'
    def label(k):return METHODS[k]+(' · 月' if k in ('cm','cg','eq') else ' · 日')
    def link(folder,name):return f'<a href="../{folder.name}/{name}.csv">{name}</a>'
    title='排在最前面的股票，后续表现更好吗？'
    body=f"""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{title}</title><style>
body{{font:16px/1.75 system-ui;background:#f6f8fa;color:#1b3042;margin:0}}main{{max-width:1060px;margin:auto;padding:4vw}}
header{{border-bottom:2px solid #087164}}small,a,strong{{color:#07685f}}h1{{font-size:clamp(24px,4vw,37px);line-height:1.3}}h2{{font-size:21px;margin-top:1.8em}}
div{{overflow:auto}}table{{background:white;width:100%;border-collapse:collapse;white-space:nowrap;font-size:15px;font-variant-numeric:tabular-nums}}
th,td{{text-align:right;padding:10px 13px;border-bottom:1px solid #dce6eb}}th:first-child,td:first-child{{text-align:left}}th{{background:#deefec}}a{{display:inline-block;margin-right:1em}}p{{max-width:56em}}@media print{{table{{font-size:10px}}th,td{{padding:4px}}}}
</style><main><header><small>量化研究　/　V4.0　/　2015–2020 开发段　/　C 级价格诊断</small><h1>{title}</h1>
<p>长线三种方法的前 20 只都落后于同池，扩大到排名前五分之一时方向翻转。短线反转领先，但大部分差额集中在少数缺乏第二来源开盘价的股票。<strong>五种方法都还不能认定有效。</strong></p></header>
<h2>前 20 只和前 20% 有什么差别？</h2>
<p>每期先算各组的已知价格变化贡献，再减去同期全部可评分股票的已知贡献。下表为每期平均差，单位为百分点。正数表示已知部分领先。长线 70 个月，短线 1,508 个交易日。</p>"""
    body+=table('方法 前20只 前20% 前20%中第21名起 前20%减后20% 前20只覆盖 同池覆盖',[
       [label(k),*map(fmt,v[2:6]),f'{v[6]:.2f}%',f'{v[9]:.2f}%'] for k in METHODS for v in [data[k,'全段']]])
    body+='<p>原规则固定选 20 只。前 20% 按冻结名次取人数向上取整，包含前 20 只。第 21 名起只用于解释差异。分组是在看到初版结果后做的探索，不能据此改选股门槛或声称通过验证。各组保留原分母，缺口不补零、不换股，覆盖率按期平均。</p>'
    body+='<h2>前半段和后半段是否一致？</h2><p>按时间等分。长线每半段 35 个月，短线每半段 754 日。比较口径与上表相同。</p>'
    body+=table('方法 前20只·前半 前20只·后半 前20%·前半 前20%·后半 前20%领先年份',[
        [label(k),*[fmt(data[k,s][i]) for i in [2,3] for s in ['前半','后半']],str(sum(data[k,str(y)][3]>0 for y in range(2015,2021)))+'/6'] for k in METHODS])
    body+='<h2>短线反转的正值来自哪段时间？</h2><p>为与首版大涨核查逐笔对齐，下表用行业代码复核前的原始可计席位。开盘到收盘、收盘到下一交易日开盘均按入场价计算贡献差，二者可以相加。单位为百分点。</p>'
    ann=[r for r in rows(B/'日内隔夜分年.csv') if r['method']=='down_r']
    body+=table('时段 日内 隔夜 合计 其中大涨缺参照 其余贡献',[[r['year'],fmt(day),fmt(gap),fmt(day+gap),fmt(j),fmt(day+gap-j)]
      for r in ann for day,gap,j in [(float(r['day_pp']),float(r['overnight_pp']),float(r['jump_day_pp'])+float(r['jump_overnight_pp']))]])
    body+='<p>大涨缺参照指原榜中涨幅至少 50%、两端都缺第二来源同代码开盘参照的 65 个席位。按原榜和同池权重之差拆分，余项未重排。缺参照不能直接判为错价。隔夜贡献不代表能在收盘买到或在开盘卖出。</p>'
    body+='<h2>这次能确认到哪里？</h2><p>只发生行业分类变更且两端价格、日量都符合条件的 201 条同池记录恢复价格诊断，覆盖榜内 11 席。64,520 席仍缺 408 席。两侧价格齐全的只有 3 个月和 4 个交易日。分红、税费、交易成本及实际成交尚未计入本表。</p>'
    body+='<p>34 份现金收购原件与供应商金额作了比对。26 份满足金额、日期提及和交易条款初筛，涉及 17 个榜内席位。其余 8 份留待核实。即使按这些候选金额计，三种长线方法的平均差仍为负。未核实到账，未计入价格。</p>'
    body+='<h2>逐项查证</h2><a href="固定榜与分组对照.csv">分年及两半对照</a>'+''.join(link(B,n) for n in ['逐期五组','五组汇总','日内隔夜逐期','日内隔夜分年'])+''.join(link(E,n) for n in ['五榜影响','行业代码复核','收购条款情景','反转大涨拆解','逐期核对'])+'</main></html>'
    (td/'排名与收益.html').write_text(body)

if __name__=='__main__':
    guard(DEST)
    with external_output_lock(M/'V4.0.lock'):
        if not DEST.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,data=build(td)
                html(td,data)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,grade='C',formal=False,files={p.name:sha(p) for p in td.iterdir()}))
                guard(DEST)
                td.rename(DEST)
        check(all(sha(DEST/k)==v for k,v in read(DEST/'复验.json')['files'].items()),'readback')
        print(DEST,sha(DEST/'复验.json'))
        for r in rows(DEST/'固定榜与分组对照.csv'):
            if r['segment'] in ('全段','前半','后半'):
                print(r['method'],r['segment'],*[round(float(r[k]),4) for k in ('top20_diff_pp','first_fifth_diff_pp','rest_of_first_diff_pp')])

