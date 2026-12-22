"""04. Reconcile original numeric precision, post-transaction ownership and indistinguishable lines."""
from verify_quote_public_v321 import (AUDIT,OUT,DEST,REPORT,ORIGINAL,D,ET,package,bars,match,contents,check,read,sha,
    bind,Path,guard,M,write,csvfile,record,task_check,external_output_lock,connect,TemporaryDirectory,Counter,defaultdict)
from decimal import ROUND_HALF_UP
from html import escape
from urllib.parse import urlsplit
HERE=Path(__file__).resolve()
BASE=OUT/('精度与股数-'+sha(HERE)[:12])
RESULT=BASE/'复验.json'
def consistent(raw,old):
    return (not raw and not old) or bool(raw and old and (D(raw)==D(old) or D(raw).quantize(D('.01'),rounding=ROUND_HALF_UP)==D(old)))
def review(db,td):
    task_check()
    pins={}
    bind(AUDIT,'c5b52645929686a20987332568c1e39bd13c42b57a2035d3f0f169632c0e46df',pins)
    for doc in [AUDIT,REPORT]:
        entry=read(doc)
        for path,sig in entry['pins'].items():check(sha(Path(path))==sig,path)
        for n,h in entry['files'].items():bind(doc.parent/n,h,pins)
    rows=contents(DEST/'监管申报范围.csv')
    tr=package(rows,pins)
    meta={(r['acc'],r['row_id']):r for r in rows}
    rg=bars(db,pins)
    results=[]
    taken=defaultdict(list)
    labels={'PRIMARY_ONLY':'仅主源','REFERENCE_ONLY':'仅参考源','BOTH':'两者均含','NEITHER':'均不含','NO_PRICE':'缺数值'}
    for item in contents(OUT/'逐份核对.csv'):
        acc=item['accession']
        p=ORIGINAL/urlsplit(item['source']).path.split('/data/')[1]
        raw=p.read_bytes()
        root=ET.fromstring(raw[raw.index(b'<ownershipDocument'):raw.index(b'</ownershipDocument>')+20])
        row=meta[acc,item['quarter_row']]
        sub,t=tr[row['part'],row['acc'],row['row_id']]
        choices=[]
        for idx,a in enumerate(root.findall('./nonDerivativeTable/nonDerivativeTransaction'),1):
            def val(k):return (a.findtext(k) or '').strip()
            if (val('transactionDate/value'),val('securityTitle/value'),val('transactionCoding/transactionCode'),
                val('transactionAmounts/transactionAcquiredDisposedCode/value'),val('ownershipNature/directOrIndirectOwnership/value'))!=(
                row['dt'],row['title'].strip(),row['kind'],t['TRANS_ACQUIRED_DISP_CD'],t['DIRECT_INDIRECT_OWNERSHIP']):continue
            if not consistent(val('transactionAmounts/transactionShares/value'),t['TRANS_SHARES']):continue
            if not consistent(val('postTransactionAmounts/sharesOwnedFollowingTransaction/value'),t['SHRS_OWND_FOLWNG_TRANS']):continue
            choices.append((idx,val('transactionAmounts/transactionPricePerShare/value')))
        check(choices,'identity '+acc)
        positions=tuple(n for n,_ in choices)
        taken[acc,positions].append(item['quarter_row'])
        values={v for _,v in choices}
        check(len(values)==1,'unresolved price set '+acc)
        price=next(iter(values))
        if item['matches']=='1':check(positions==(int(item['xml_row']),) and price==item['original_price'],'prior link')
        old=item['quarter_price']
        same=consistent(price,old)
        status='无结构价' if not price and not old else '数值一致' if price and old and D(price)==D(old) else '分位舍入相符' if same else '另有分歧'
        inside=match(price,rg[row['ticker'],row['dt']])
        evidence=item['note_type']
        if len(choices)>1:evidence='交易行无法一一对应，组内原价相同'
        if row['ticker']=='MMLP':evidence='Common Units，股数与事后持有数按季包精度匹配，未确认普通股身份'
        results.append([row['ticker'],row['dt'],row['front']=='True',acc,row['row_id'],'|'.join(map(str,positions)),len(positions)==1,
               old,price,status,labels[item['quarter_range']],labels[inside],evidence,item['source']])
    used=set()
    for (acc,group),items in taken.items():
        check(len(group)==len(items) and len(items)==len(set(items)) and all((acc,i) not in used for i in group),'count mismatch')
        used.update((acc,i) for i in group)
    check(len(used)==len(results)==73,'line count')
    cols='代码 日期 前20 申报号 季包行号 原件候选行 单行唯一 季包价格 原件结构价 精度对照 季包所在区间 原件所在区间 限制 原件'.split()
    csvfile(td/'申报精度对照.csv',[cols]+results)
    changes=[x for x in results if x[10]!=x[11]]
    same_day=[x for x in results if x[1]=='2021-04-12' and x[11]=='仅主源']
    counts=Counter(r[9] for r in results)
    totals=dict(rows=len(results),unique=sum(x[6] for x in results),counts=dict(counts),changed=len(changes),
       changed_tickers=sorted(set(x[0] for x in changes)),cluster_primary=len(same_day),cluster_tickers=len({x[0] for x in same_day}))
    check(len(changes)==4 and all(x[0]=='GEVO' and x[11]=='两者均含' for x in changes),'changed intervals')
    check(len(same_day)==17 and totals['cluster_tickers']==11,'cluster')
    page="""<!DOCTYPE html><html lang="zh"><meta charset="utf-8"><meta name="viewport" content="width=device-width">
    <title>开盘行情差异 · 监管材料复核</title><style>body{max-width:1030px;margin:42px auto;padding:0 18px;font:16px/1.7 system-ui;color:#15304b}a{color:#076561}
    section{overflow:auto}table{width:100%;border-collapse:collapse;font-size:14px;text-align:right}th,td{padding:8px;border-bottom:1px solid #d8e1eb;white-space:nowrap}th{background:#eff5f8}
    td:first-child{text-align:left}h2{font-size:20px;margin:30px 0 8px}</style>
    <small>V3.2.1　2026-12-16　短线历史核验</small><h1>4 月 12 日的差异集中在哪一方？</h1>
    <p>在 2021 年 4 月 12 日的固定组里，Kibot 的日内价格范围和成交量均有需要复查的地方。缺少独立开盘记录，暂不能确认正确开盘价。下表核对 1,462 个固定代码，按日期各自比较。</p>"""
    def table(header,rows):
        return '<section><table>'+''.join('<tr>'+''.join(f'<{tag}>{escape(str(z))}</{tag}>' for z in row)+'</tr>' for tag,row in [('th',header)]+[('td',row) for row in rows])+'</table></section>'
    stats=read(REPORT)['stats']
    data=[]
    for a,b in zip(stats['volume'],stats['form_daily'],strict=True):
        check(a[0]==b[0],'day')
        data.append([a[0],a[2],a[3],a[4],b[1],b[4],b[5],b[6]])
    page+=table('日期 报送同码 主源量较低 参考量较低 申报笔数 仅主源含价 仅参考含价 均不含'.split(),data)
    page+='<p>主源为 Sharadar，参考为 Kibot。量较低指某源成交量低于 FINRA 同代码报送量。申报价格按当日非衍生买卖记录核对，含修订、均价及不同交易方式。仅作范围诊断，不能据此替换行情。</p>'
    page+='<h2>4 笔 GEVO 记录因精度改变判断</h2>'+table('代码 日期 季包价格 原件价格 季包所在区间 原件所在区间'.split(),[[r[i] for i in [0,1,7,8,10,11]] for r in changes])
    page+=f"""<h2>原件复核覆盖</h2><p>从 SEC 季包回查 612 条买卖记录。前 20 关联的 47 条与其他 26 条例外，合计 73 条，涉及 63 份申报。其中 {totals['unique']} 条可唯一定位，VERU 的 4 条仅组内同价。未将加权价格、发行价格或交易日内其他时点的金额作为开盘价。未变更原榜或开启收益。</p>"""
    page+='<p>'+ ' · '.join('<a href="'+s+'">'+s.rsplit('/',1)[-1][:-4]+'</a>' for s in ['申报精度对照.csv','../../全键量价索引.csv','../../同组监管量对照.csv','../../同组申报价格对照.csv'])+'</p></html>'
    (td/'监管复验.html').write_text(page,encoding='utf-8')
    return dict(pins=pins,code=sha(HERE),files={p.name:sha(p) for p in td.iterdir()},totals=totals,formal=False,returns_read=False,
        applied=0,labels_released=0,scope='SEC 季包价格与原件按同日价格范围复验。交易股数与持股数保留原值，只核对两位小数四舍五入是否一致。不按价格选择交易行。同组未唯一绑定的行保留。未用监管数据作价格替换。')
if __name__=='__main__':
    guard(BASE,4<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        td=Path(tmp)
        result=review(db,td)
        write(td/RESULT.name,result)
        if not BASE.exists():td.rename(BASE)
        check(read(RESULT)==result and all(sha(BASE/n)==h for n,h in result['files'].items()),'verify')
        record('04',RESULT)
        print(RESULT,sha(RESULT),result['totals'])

