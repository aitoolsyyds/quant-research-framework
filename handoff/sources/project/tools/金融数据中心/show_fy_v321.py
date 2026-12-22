"""05. Standalone historical comparison page. Reconcile links, displayed seats and evidence before registration."""
from verify_fy_replay_v321 import BEFORE,INPUT,AUDIT,OUT as CHECKED
from fy_replay_v321 import NAMES,PRIOR,FS,PKG,REPORT
from fy_xml_context_v321 import DOC,REPORT as FINAL
from fy_priority_v321 import Path,M,guard,check,sha,bind,read,write,task_check,external_output_lock,record,TemporaryDirectory,Counter,defaultdict,rows,connect,csvfile
import os,sys,re
from html import escape,unescape
from html.parser import HTMLParser
CODE=Path(__file__).resolve()
def href(base,p,title):
    return '<a href="'+escape(os.path.relpath(p,base))+'">'+escape(title)+'</a>'
class Test(HTMLParser):
    def __init__(self):
        super().__init__()
        self.entries=[]
        self.links=[]
        self.inseat=False
    def handle_starttag(self,k,attrs):
        if k=='a':self.links.append(dict(attrs)['href'])
        if k=='td' and 'data-key' in dict(attrs):
            self.inseat=True
            self.entries.append([dict(attrs)['data-key'],''])
    def handle_endtag(self,k):
        if k=='td':self.inseat=False
    def handle_data(self,s):
        if self.inseat:self.entries[-1][1]+=s
def assemble(x,sig):
    task_check()
    out=CHECKED/('月末对照-'+sha(CODE)[:12]+'-'+sig[:8])
    guard(out,2<<30)
    pins={}
    for p,h in [(AUDIT,'c2d1a7fbec62392db8519b7d8ffbc92564fcd930e00083b14084c6eb3488794a'),
                (INPUT,'9a6831f01673f65c61c42c076399372b6a8f34436996a7c8d7b9ababf3c49df1'),
                (DOC/'证据.json','f4422a75f1f22fb3776211d535acc3d5ad82b9254208cca75faa75216368bd8d'),
                (PKG,'566db93f3d41848e1c536beb24ca6c7d08444934f5632c1732d430e2f2c81265'),(x,sig)]:
        bind(p,h,pins)
        check(not read(p)['returns_read'] and not read(p)['formal'],'scope')
        for n,v in read(p).get('files',{}).items():bind(p.parent/n,v,pins)
    primary={r['idx']:r for r in rows(DOC/'重点原报.csv')}
    legacy={r['申报编号']:r['状态'] for r in rows(x.parent/'旧报重核.csv')}
    stats=rows(BEFORE/'月度影响.csv')
    seats=rows(BEFORE/'逐月前20.csv')
    active={r['idx'] for r in seats if r['年度标签补入']=='True'}
    check(len(active)==100 and active<=primary.keys(),'new top')
    evidence=['idx 主档代码 申报编号 复排前20涉及 季包 主件 补查 原件'.split()]
    states=Counter()
    for ix,r in primary.items():
        status=legacy.get(r['申报编号'],r['申报主件'])
        if ix in active:states[status]+=1
        evidence.append([ix,r['代码'],r['申报编号'],int(ix in active),r['季包结论'],r['申报主件'],status,r['来源']])
    check(not any('冲突' in k for k in states),'conflicting critical input')
    info=read(REPORT)
    index={(r['月末'],r['榜单']):r for r in stats}
    dates=sorted({r['月末'] for r in stats},reverse=True)
    table={(r['月末'],r['榜单'],int(r['名次'])):r for r in seats}
    check(len(dates)==132 and len(index)==528 and len(table)==10560,'coverage')
    blocks=['''<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>2015–2025  长线月末财年对照</title>
<style>
body{max-width:1020px;margin:auto;padding:28px 4vw 64px;color:#172e44;font:16px/1.6 system-ui;background:#f7f9fa}h1{font-size:clamp(24px,4vw,36px);line-height:1.22;margin-top:.45em}
a{color:#055988;text-underline-offset:3px}small{font-size:13px;color:#47596a}aside{padding:14px 18px;background:#fff1d6;border-left:3px solid #c97f14}
nav{line-height:2.3}nav a{margin-right:12px}table{width:100%;background:white;border-collapse:collapse;font-variant-numeric:tabular-nums;white-space:nowrap}
td,th{border-bottom:1px solid #dee5eb;padding:7px 10px;text-align:left}th{color:#3a5168;background:#e8eff3}summary{padding:13px 0;cursor:pointer}details{border-bottom:1px solid #c1cfda}summary:hover,a:hover{color:#006962}
section{overflow:auto}.add{background:#dbf4eb;color:#005140}.other{background:#e5eeff}h2{margin-bottom:4px}p{max-width:57em}
</style><body id="top"><small>V3.2.1　/　长线研究试排　/　2015–2025</small>
<h1>按实际财年核对后，哪些月份换了股？</h1>
<p>等权榜在 132 个月中有 90 个月更换了前 20 名成员，合计 178 个席位。其中 168 席来自补入的年度记录，另 10 席来自同池百分位变化。席位按月统计，同一只股票可能出现多次。</p>
<aside>仅作事后研究。补入的等权前 20 席位全部存在供应商后更新记录。未确认当时收到的版本，未读取后续收益，不能据此判断策略效果、成交能力或买卖。</aside>
<h2>覆盖和成员变化</h2><section><table><tr><th>口径</th><th>原股票月</th><th>复排股票月</th><th>换股月份</th><th>新增席位</th></tr>''']
    for k,title in zip(['g','cm','cg','eq'],NAMES):
        old,n,changes,_,_,months=info['metrics'][k]
        blocks.append(f'<tr><td>{title}</td><td>{old:,}</td><td>{n:,}</td><td>{months} / 132</td><td>{changes}</td></tr>')
    blocks.append('</table></section><p>两项都有值的股票组成同池。单项毛利榜使用自己的可评分范围。每月重新计算各自的百分位，再将同池两项等权平均。原榜与对照榜均保留缺口。</p>')
    blocks.append('<p>复排前 20 涉及的 100 份补入年报按原件核查结果分组。'+'，'.join(escape(k)+' '+str(v)+' 份' for k,v in states.items())+'。原件与摘要财年不同的记录仅据真实期间作对照，不据此认定财年归属。结构化原件与季度数据包均源自 SEC。</p>')
    files=[(BEFORE/'逐月前20.csv','逐月前 20'),(BEFORE/'月末全榜.parquet','全池数据'),(BEFORE/'月度影响.csv','月度变化'),
      (BEFORE/'窗口差异.csv','观察窗口'),(out/'原件核对.csv','重点原件'),(x.parent/'旧报重核.csv','旧报补查'),(FS/'季包逐份.csv','405 份季包对照'),(AUDIT,'独立复算')]
    blocks.append('<nav>'+''.join(href(out,p,s) for p,s in files)+'</nav><h2>逐月查看</h2><p>表中为主档代码，括号内为原名次。浅绿标记财年核对补入，浅蓝标记原有评分进入前 20。按永久编号和信号日查完整数据。</p>')
    blocks.append('<nav>'+''.join(f'<a href="#y{year}">{year}</a>' for year in range(2025,2014,-1))+'</nav>')
    for j,d in enumerate(dates):
        if j%12==0:blocks.append(f'<h2 id="y{d[:4]}">{d[:4]}　<small><a href="#top">回到顶部</a></small></h2>')
        u=index[d,'同池等权']
        blocks.append(f'<details{" open" if j==0 else ""}><summary><b>{d}</b>　同池 {u["原可评"]} → {u["复排可评"]}　等权榜更换 {u["新成员"]} 席</summary><section><table><tr><th>名次</th>'+''.join('<th>'+n+'</th>' for n in NAMES)+'</tr>')
        for rank in range(1,21):
            blocks.append(f'<tr><th>{rank}</th>')
            for i,n in enumerate(NAMES):
                r=table[d,n,rank]
                label=r['主档代码']+' ('+(r['原名次'] or '补入')+')'
                style='add' if r['年度标签补入']=='True' else 'other' if int(r['原名次'])>20 else ''
                blocks.append(f'<td class="{style}" data-key="{d}/{i}/{rank}" title="{escape(r["永久ID"])}">{escape(label)}</td>')
            blocks.append('</tr>')
        blocks.append('</table></section></details>')
    blocks.append('</body></html>')
    with TemporaryDirectory(dir=CHECKED) as tmp:
        td=Path(tmp)
        csvfile(td/'原件核对.csv',evidence)
        file=td/'历史月末对照.html'
        file.write_text(''.join(blocks),encoding='utf8')
        parser=Test()
        parser.feed(file.read_text(encoding='utf8'))
        parser.close()
        check(len(parser.links)==30 and all((td/p).is_file() for p in parser.links if not p.startswith('#')),'links')
        shown=dict(parser.entries)
        check(len(shown)==len(parser.entries)==10560,'display')
        with connect() as db:
            db.read_parquet(str(BEFORE/'月末全榜.parquet')).create_view('data0')
            for j,k in enumerate(['g','cm','cg','eq']):
                data=db.execute(f'select d,{k}_rank,ticker_hint,before_{k} from data0 where {k}_rank<=20').fetchall()
                check(len(data)==2640 and all(shown[f'{d}/{j}/{rank}']==f'{t} ({old or "补入"})' for d,rank,t,old in data),k)
        doc=dict(pins=pins,code=sha(CODE),files={p.name:sha(p) for p in td.iterdir()},states=dict(states),formal=False,returns_read=False,
            scope='132个月、4种口径。核对页面内容及证据路径，10,560 个席位与全池一致。历史收件、权益、交易资格、成本后有效性未放行。')
        proof=out/'页面验收.json'
        write(td/proof.name,doc)
        if not out.exists():td.rename(out)
        check(read(proof)==doc and all(sha(out/k)==v for k,v in doc['files'].items()),'readback')
        record('05',INPUT)
        record('05',AUDIT)
        record('05',proof)
        print(proof,sha(proof),states)
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):assemble(FINAL,'9a72a412fde4e537c41607d0c8880aaa8e1a823726f82160c9edff52d43ec935')
