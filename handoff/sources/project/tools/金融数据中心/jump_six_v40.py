"""Cross-check the six largest reversal price gains by security, SEC acceptance, and quote source."""
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile
from datetime import datetime
from math import fsum,isclose
import csv
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,inputs
from jump_report_v40 import OUT as R,J,TR,X,rows,save
from venue_dates_v40 import RAW,verify_doc,clean,compact,PACKAGE,filings,RECEIPT
from sec_snapshot import verify
from kibot_reference import LEDGER,BRANCH,inventory
CODE=Path(__file__).resolve()
OUT=X/('反转六次大涨取证-'+sha(CODE)[:12])
NOTE='仅开发段事后核查。发行人文件、同代码报送与异源开盘分别登记。不假定开盘成交或资格通过。'
DOCS=["1327467/000114420415016717/v403198_10k.htm","1326190/000119312518248492/d486131d10q.htm","1261249/000110465919056670/a19-17599_110q.htm","1548187/000143774919009543/soly20190331_10q.htm","1670349/000156459020009011/usws-10k_20191231.htm","811240/000156459020013794/biol-10k_20191231.htm"]
TERMS=['nasdaq capital market since november 11, 2013 under the symbol “cpxx”',
       'our common stock is listed on the nasdaq global market','agrx the nasdaq capital market',
       'common stock soly the nasdaq stock market llc','usws uswsw nasdaq capital market',
       'biol the nasdaq stock market llc']
def run(db,td):
    pins=inputs(db)
    db.fetchall()
    for folder,h in [(J,'1fc157114cf05ca148cd651a6e639b0c900b323e1ec1b60a8e6d8470de68755a'),(R,'8c942d1bd1e1a0829eb9616f4cb4527cb311e80c1f1ecf62fef2fe28af1791ba'),(TR,'0f01c855afe21e1f57c8d9b1062324c67a6f2c0d87f8c0b6bfe1b8d244a1c126')]:
        meta=folder/'复验.json'
        check(sha(meta)==h and not read(meta)['formal'],meta)
        pins[str(meta)]=h
        for f,h0 in read(meta)['files'].items():
            check(sha(folder/f)==h0,f)
            pins[str(folder/f)]=h0
    check(verify()=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','SEC index')
    pins[str(RECEIPT)]=sha(RECEIPT)
    refs=inventory()
    pins[str(LEDGER)]=sha(LEDGER)
    orig=[r for r in rows(J/'同一交易窗口.csv') if r['signal0']]
    a=sorted(orig,key=lambda r:-float(r['px']))[:6]
    check([r['ticker'] for r in a]==['CPXX','ALT','AGRX','SOLY','USWS','BIOL'],'top6')
    out=[]
    with ZipFile(PACKAGE) as z:
        for r,rel,term in zip(a,DOCS,TERMS,strict=True):
            sym=r['ticker']
            cik,acc,name=rel.split('/')
            form='10-K' if sym in ('CPXX','USWS','BIOL') else '10-Q'
            [rec]=[k for k in filings(z,cik.zfill(10),form) if k[0].replace('-','')==acc and k[1]==form and k[6]==name]
            info=verify_doc(rel)
            p=RAW/rel
            pins[str(p)]=info['sha256']
            pins[str(p.with_suffix('.htm.json'))]=info['receipt']
            s=compact(clean(p.read_text(errors='replace')))
            check(term in s and (sym!='ALT' or 'subject to potential delisting' in s),'registration '+sym)
            [(ct,en,ex,rank,url)]=db.execute("""select cutoff,en,ex,down_r,t.secfilings from pool p join w using(lane,d,en,ex)
                join tickers t on t.ticker=p.ticker and 'SHARADAR:'||t.permaticker=p.sid and t."table"='stocks'
                where p.lane='short' and p.sid=? and p.d=? and p.ticker=?""",[r['sid'],r['signal0'],sym]).fetchall()
            check(datetime.fromisoformat(rec[5])<=ct and str(en)==r['en'] and str(ex)==r['ex']
               and url.endswith(cik.zfill(10)) and rank==int(r['pos0']),'dates')
            modes=[]
            for mode,index in refs.items():
                if sym not in index:continue
                f=BRANCH/'raw/kibot'/mode/(sym+'.csv')
                check(sha(f)==index[sym]['sha256'],'ref hash')
                pins[str(f)]=sha(f)
                points={}
                with f.open() as stream:
                    for line in csv.reader(stream):
                        if line[0] in (en.strftime('%m/%d/%Y'),ex.strftime('%m/%d/%Y')):points[line[0]]=float(line[1])
                        if len(points)==2:break
                check(points=={en.strftime('%m/%d/%Y'):float(r['buy']),ex.strftime('%m/%d/%Y'):float(r['sell'])},'open match')
                modes.append(mode)
            check((sym=='ALT')==bool(modes),'reference')
            out.append(dict(ticker=sym,sid=r['sid'],signal=r['signal0'],cutoff=ct.isoformat(),rank=rank,en=en,ex=ex,
                filing=form,accepted=rec[5],url='https://www.sec.gov/Archives/edgar/data/'+rel,term=term,sha256=info['sha256'],
                price1=r['buy'],price2=r['sell'],px=float(r['px']),pp=float(r['pp']),kibot=','.join(sorted(modes)),
                prints=bool(r['reported_in'] and r['reported_out'] and min(float(r['reported_in']),float(r['reported_out']))>0),
                above_day=float(r['vol0'])>1))
    save(td/'六次大涨.csv',out)
    check(sum(r['prints'] for r in out)==5 and sum(r['above_day'] for r in out)==1,'volume evidence')
    [fee]=[r for r in rows(TR/'成交压力与临界值.csv') if r['method']=='down_r' and r['scope']=='top20'
           and r['shift']=='0' and r['baseline']=='both']
    diags=[]
    for group,part in [('six',out),('without_second_open',[r for r in out if not r['kibot']]),
                       ('above_day',[r for r in out if r['above_day']])]:
        gain=fsum((float(z['price2'])/float(z['price1'])-1)*5/1507 for z in part)
        check(isclose(gain,fsum(z['pp'] for z in part)),'contributions')
        lo,hi=[float(fee['other25_pp_'+b])-gain for b in ['lo','hi']]
        diags.append(dict(group=group,n=len(part),pp=gain,rest_lo=lo,rest_hi=hi))
    save(td/'证据敏感度.csv',diags)
    check(isclose(diags[0]['pp'],float(rows(R/'贡献集中度.csv')[6]['pp'])),'six tie')
    state='跨过零' if diags[1]['rest_lo']<=0<=diags[1]['rest_hi'] else '未跨零'
    table='\n'.join(f"|[{v['ticker']}]({v['url']})|{v['en']}|{v['px']*100:+.1f}%|{v['pp']:+.4f}|{'一致' if v['kibot'] else '缺'}|{'两日' if v['prints'] else '仅退出日'}|" for v in out)
    (td/'反转六次大涨.md').write_text(f"""# 短线反转的六次最大涨幅

**这六次的价格贡献合计为日均 +0.0609 个百分点，超过原时点扣费后的已知优势。** 只有 ALT 有第二来源的两端开盘价。若只单列其余五次的选股端价格贡献，日均已知差为 {diags[1]['rest_lo']:+.4f} 至 {diags[1]['rest_hi']:+.4f} 个百分点，区间{state}。若六次全部单列，余下为 {diags[0]['rest_lo']:+.4f} 至 {diags[0]['rest_hi']:+.4f} 个百分点。缺少第二来源并不意味着价格错误。

|证券及当时申报|起算日|开盘至下次开盘|日均贡献，百分点|异源开盘核对|同代码成交报送|
|---|---|---:|---:|---|---|
{table}

六份申报均在信号锁定前获 SEC 接收，支持 Nasdaq 挂牌线索。CPXX 文件距信号较远，ALT 曾披露上市合规风险，USWS 需与权证 USWSW 区分。仅凭这些文件无法证明每个交易日的资格。ALT 的 Kibot 三种价格选项来自同一来源，均为 4.34 至 19.61 美元。FINRA 同代码记录只提示有成交报送，无法还原开盘可得数量。AGRX 的所需股数超过全天记录量。

原定前 20 只，开发段 1,507 个可配对交易日。基准与选股组单边按 0.25% 另估卖出费，未核持仓只在估费时按两倍上限。这里按单次选股端价格贡献做事后拆分，对照、权重、现金和费用不变。区间未覆盖未知回报，未核实际成交。2021 年起仍封存。

[五种方法与成交压力](../{R.name}/大涨与开盘压力.md) · [逐股依据](六次大涨.csv) · [贡献敏感度](证据敏感度.csv)
""")
    return pins,dict(filings=6,second_quote=1,prints_both=5,diagnostics=diags)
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

