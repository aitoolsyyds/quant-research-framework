"""Offline date viewer and full-date CSV extraction for verified diagnostic boards."""
import csv,json,sys
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import defaultdict
from center import M,check,read,write,sha,guard,external_output_lock
from trial_v32 import task_check,record,csvfile
from normalize import connect
from verify_history_boards_v32 import OUT,BASE,NAMES

SCRIPT=Path(__file__).resolve()
REPORT=OUT/'历史排名核对.json'
BOARD=OUT/('查看名单-'+sha(SCRIPT)[:12])
PAGE='历史五榜.html'
LONG=['eq','cm','cg','m','g']
SHORT=['up','down']
def prepare():
    task_check()
    check(sha(REPORT)=='193f80f99501dcde259926dbedd02b40c99823c69443327222814954c06fdab8','summary')
    r=read(REPORT)
    check(all(sha(OUT/k)==h for k,h in r['files'].items()) and not r['returns_read'] and not r['formal'],'summary files')
    for year,h in r['parts'].items():
        p=BASE/year/'核对.json'
        check(sha(p)==h and all(sha(p.parent/k)==v for k,v in read(p)['files'].items()),'year')
    periods={'long':{},'short':{}}
    with (OUT/'逐期诊断覆盖.csv').open(encoding='utf-8-sig') as f:
        for d,freq,n,a,b,j,blocked in list(csv.reader(f))[1:]:
            lane='long' if freq=='月末' else 'short'
            check(d not in periods[lane] and int(blocked)==1,'period')
            periods[lane][d]=[int(n),int(a),int(b) if b else 0,int(j)]
    return periods

def selection(periods,key,day):
    check(key in NAMES,'unknown variant')
    lane='long' if key in LONG else 'short'
    check(day in periods[lane],'not an observation date')
    values=periods[lane][day]
    n=values[1 if key=='m' else 2 if key=='g' else 3]
    return lane,values[0],n

def extract(periods,key,day,tmp):
    lane,total,n=selection(periods,key,day)
    long=lane=='long'
    src=BASE/day[:4]/('月末诊断.parquet' if long else '每日诊断.parquet')
    gap={'m':'mom_gap','g':'gp_gap','up':'roc_gap','down':'roc_gap'}.get(key,"concat_ws(' / ',mom_gap,gp_gap)")
    fields='momentum_raw,gp_raw,route,reportperiod' if long else 'roc_raw,null,null,null'
    with connect() as db:
        db.execute("set timezone='UTC'")
        result=db.execute(f"""select d,sid,ticker_hint,diagnostic_grade,{key}_pos,{key}_score,
            {fields},{gap},venue_issue,cutoff::varchar,a_risk,identity_hint
            from read_parquet(?) where d=? order by {key}_pos nulls last,sid""",[str(src),day]).fetchall()
    check(len(result)==total==len(set(t[1] for t in result)) and
          [r[4] for r in result if r[4]]==list(range(1,n+1)) and
          all(r[4] or r[10] for r in result),'missing')
    path=tmp/(day+'-'+key+'.csv')
    csvfile(path,[['观察日','永久ID','主档代码线索','诊断级别','名次','百分位分数','动量小数' if long else 'ROC百分数',
        '毛利资产比小数','财报分支','报告期','未评分原因','资格异议','截止UTC','价格风险位','身份线索']]+result)
    return path

def payload(periods):
    seats=defaultdict(list)
    with (OUT/'历史诊断前20.csv').open(encoding='utf-8-sig') as f:
        data=csv.reader(f)
        next(data)
        for d,k,i,s,t,score,a,b,n,base,ver in data:
            lane,total,count=selection(periods,k,d)
            v=seats[k+d]
            check(len(v)+1==int(i) and total==int(base) and count==int(n),'top')
            v.append([s[9:],t,float(score),float(a) if a else None,float(b) if b else None,ver])
    for lane,keys in [('long',LONG),('short',SHORT)]:
        for d in periods[lane]:
            for k in keys:
                check(len(seats[k+d])==min(20,selection(periods,k,d)[2]),'top seats')
    return dict(names=NAMES,periods=periods,top=seats,keys=dict(long=LONG,short=SHORT))

HTML="""<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><title>2015–2025 历史五榜</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#f4f5ef;color:#153334;font:15px/1.6 system-ui,-apple-system,'PingFang SC',sans-serif}
main{max-width:1180px;margin:auto;padding:26px 4% 52px}
header,article{padding:24px;border-radius:16px;background:white;margin-bottom:18px;border:1px solid #d7e0da}
header{background:#143934;color:#fff}small{color:#b9dad0;letter-spacing:.04em}
p{margin:7px 0}h1{font-size:clamp(23px,4vw,34px);margin:10px 0}h2{font-size:20px;margin:0}
nav,footer,.tools{display:flex;flex-wrap:wrap;gap:10px;align-items:end}nav{margin-top:18px}
button,select{background:white;color:#163e3c;padding:9px 12px;border:1px solid #bdcfc7;border-radius:8px;font:inherit;cursor:pointer}
button:disabled{color:#889c92;cursor:default}nav button[aria-pressed=true]{background:#baf2d7;color:#042c27}
label{display:grid;gap:4px;font-size:13px}select{font-size:15px}
#stats{background:#edf5ef;padding:12px 15px;border-radius:8px;margin:16px 0}
#caution{color:#9d4614;font-weight:600}a{color:#185e59;text-underline-offset:4px}
.scroller{overflow:auto}table{width:100%;border-collapse:collapse;white-space:nowrap;font-size:14px;font-variant-numeric:tabular-nums}
td,th{text-align:right;border-bottom:1px solid #e2eae4;padding:9px 10px}
th{background:#f0f4ef}td:nth-child(2),th:nth-child(2){text-align:left;font-weight:600}footer{margin:8px 0 16px;gap:18px}
#notes{font-size:13px;color:#49645c;margin-top:14px}
</style></head><body><main><header><small>V3.2　·　05　/　历史研究　·　C 级诊断</small>
<h1>2015–2025 年历史五榜</h1>
<p>132 个月末，2,766 个交易日。仅检查历史输入和排序，未读取后续收益，未验证收益表现。</p>
<p>原观察集含资格待核和已隔离的证券，不能当作完整历史市场。主档代码只供定位，以永久 ID 关联。</p>
<nav><button id="long">长线 · 月末三榜</button><button id="short">短线 · 每日两榜</button></nav></header>
<article><div class="tools"><label>查看榜单<select id="method"></select></label>
<label>年份<select id="year"></select></label><label>观察日<select id="date"></select></label>
<button id="prev">前一期</button><button id="next">后一期</button></div>
<p id="stats" aria-live="polite"></p><h2 id="title"></h2><p id="caution"></p>
<div class="scroller"><table><thead><tr><th>名次</th><th>主档代码</th><th>永久 ID</th><th>百分位分数</th>
<th id="price"></th><th id="profit">毛利 / 资产</th><th id="route"></th></tr></thead><tbody id="records"></tbody></table></div>
<p id="notes"></p></article>
<footer><a href="../逐期诊断覆盖.csv">逐期分母</a><a href="../历史诊断前20.csv">全部前 20 席位</a><a href="../池外待核.csv">池外待核</a><a href="../历史排名核对.json">独立核对</a></footer>
<p>26 个月的长线同池样本不足 20 只，按实际数量展示。未评分记录与原因保存在年度全榜。风险指标不参与排名。</p>
<noscript>请使用上方 CSV 链接查看。日期选择需要浏览器允许本地脚本。</noscript>
</main><script id="data" type="application/json">__DATA__</script><script>
const $=id=>document.getElementById(id);
const data=JSON.parse($('data').textContent);
let line,dates;
function options(id,values,chosen,names={}){
 const s=$(id);
 s.replaceChildren(...values.map(v=>new Option(names[v]||v,v)));
 s.value=chosen;
}
function selectLine(l){
 line=l; dates=Object.keys(data.periods[l]).sort();
 const keys=data.keys[l];
 options('method',keys,keys[0],data.names);
 for (const k of ['long','short']) $(k).setAttribute('aria-pressed',String(k===l));
 options('year',[...new Set(dates.map(d=>d.slice(0,4)))],dates.at(-1).slice(0,4));
 choose(dates.at(-1));
}
function choose(day){
 const yr=day.slice(0,4);
 $('year').value=yr;
 options('date',dates.filter(d=>d.startsWith(yr)),day);
 render();
}
function render(){
 const d=$('date').value, k=$('method').value, long=line==='long';
 const [n,a,b,c]=data.periods[line][d];
 const size=k==='m'?a:k==='g'?b:c;
 const rows=data.top[k+d];
 $('stats').textContent='原观察集 '+n+' 只　·　可评分 '+size+' 只　·　未评分 '+(n-size)+' 只　·　覆盖 '+(size/n*100).toFixed(1)+'%';
 $('title').textContent=d+'　'+data.names[k]+'　前 '+rows.length;
 $('caution').textContent=size<20?'本期不足 20 只，不能用于完整 20 席主检验。':'';
 $('prev').disabled=d===dates[0];
 $('next').disabled=d===dates.at(-1);
 $('price').textContent=long?'12–1 月动量':'10 日 ROC';
 $('route').textContent=long?'报表分支':'风险起算日';
 $('profit').hidden=!long;
 $('notes').textContent=long?'同池三榜仅对两项均可评分的股票重算百分位。单项榜各用自己的分母。ARY 为年报，ARQ 为连续四季。横线表示本榜未使用。':'追涨按涨幅由高到低，反转按涨幅由低到高。两者都是做多研究。风险起算日只标识版本。';
 $('records').replaceChildren(...rows.map(([id,t,s,p,g,v],i)=>{
   const tr=document.createElement('tr');
   const values=[i+1,t||'待核','SHARADAR:'+id,s.toFixed(4),p===null?'—':(p*(long?100:1)).toFixed(2)+'%'];
   if(long) values.push(g===null?'—':(g*100).toFixed(2)+'%');
   values.push(long&&g===null?'—':(v||'待核'));
   for (const x of values){const td=document.createElement('td');td.textContent=x;tr.append(td)}
   return tr;
 }));
}
$('method').onchange=$('date').onchange=render;
$('year').onchange=()=>choose(dates.filter(d=>d.startsWith($('year').value)).at(-1));
$('prev').onclick=()=>choose(dates[dates.indexOf($('date').value)-1]);
$('next').onclick=()=>choose(dates[dates.indexOf($('date').value)+1]);
$('long').onclick=()=>selectLine('long');
$('short').onclick=()=>selectLine('short');
selectLine('long');
</script></body></html>"""

def run(args):
    with external_output_lock(M/'V3.2.lock'):
        periods=prepare()
        guard(BOARD)
        with TemporaryDirectory(dir=OUT) as td:
            stage=Path(td)/'ui'
            stage.mkdir()
            if args:
                check(len(args)==2,'variant day')
                p=extract(periods,*args,stage)
                dest=BOARD/'逐日全榜'
                check((BOARD/PAGE).is_file(),'run without arguments first')
                dest.mkdir(exist_ok=True)
                h=sha(p)
                csvpath=dest/p.name
                if not csvpath.exists():p.rename(csvpath)
                check(sha(csvpath)==h,'existing file')
                print(csvpath,h)
                return
            data=payload(periods)
            text=json.dumps(data,ensure_ascii=False,separators=(',',':'),allow_nan=False).replace('<',r'\u003c')
            html=stage/PAGE
            html.write_text(HTML.replace('__DATA__',text),encoding='utf8')
            meta=dict(source=sha(REPORT),program=sha(SCRIPT),html=sha(html),formal=False,returns_read=False,
                variant_dates=len(data['top']),seats=sum(map(len,data['top'].values())))
            check(meta['variant_dates']==6192 and meta['seats']==123436,'view totals')
            write(stage/'页面.json',meta)
            if not BOARD.exists():stage.rename(BOARD)
            p=BOARD/PAGE
            check(sha(p)==meta['html'] and read(BOARD/'页面.json')==meta,'render')
            check(json.loads(p.read_text().split('application/json">')[1].split('</script>')[0])==data,'payload')
            record('05',BOARD/'页面.json')
            print(p,meta)

if __name__=='__main__':run(sys.argv[1:])
