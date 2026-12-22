"""Cross-reference source events without turning mathematical consistency into permission."""
from pathlib import Path
from decimal import Decimal
import csv
from center import O, M, V, read, check, guard, sha, write, external_output_lock
from issuer_basis import clean
from normalize import connect

BASE=M/'20261216-watch-r1'
ARCHIVE=O/'01_原始数据源'
SCRIPT=Path(__file__)
SOURCES={
    '交易所官方数据/ECA2026-933':('6a2b72d86507c8a68d26a897f4b2a647c9191a0d8182c9318e08b104f06cf68f',
      ['Current Symbol: NXTC New Symbol: AVRX','one (1) share of avrx for every three (3) shares of nxtc','Marketplace Effective Date: Monday, December 14, 2026','65343E207','65343E306']),
    '交易所官方数据/ECA2026-927':('13cc5246a979b296d4f43f01c86f2afce25513d774e52d5940b3581b6fa5c92a',['CENN','1-25','December 14, 2026']),
    '其他已授权验证来源/CENN-20261214-8K':('5e02494cc6bb737d8c454ba79f6ef936518edf4dda17320986a9db5bde719aa6',['CENN','1-for-25','December 14, 2026']),
    '其他已授权验证来源/OPTT-20261214-8KA':('6ab786c0384c7e313b7f3249b59d44f106a6776e67574b680fe71b58e4eeb060',['OPTT','every 6.6 shares','one (1) share'])}


def review():
    proofs={}
    for name,(digest,anchors) in SOURCES.items():
        page=ARCHIVE/(name+'.html')
        meta=read(page.with_suffix('.json'))
        check(digest==sha(page)==meta['sha256'] and meta['url'].startswith(('https://www.sec.gov/Archives/','https://www.nasdaqtrader.com/TraderNews.aspx')),name)
        text=clean(page.read_text(errors='replace')).casefold()
        check(all(a.casefold() in text for a in anchors),name)
        proofs[name]=dict(meta,anchors=anchors)
    source=BASE/'0d4d56137d246215/short.json'
    check(sha(source)=='b409192d84bf18340b4551583d653598b64983e813aac715da396286109539f7','input')
    inputs=read(source)
    statuses={r['symbol']:r['decision'] for r in inputs['rows']}
    check(statuses['NXTC']=='UNKNOWN_ABSENT_FROM_NASDAQ_DIRECTORY' and
          statuses['AVRX']=='UNKNOWN_NO_STABLE_ID','transition')
    log=BASE/'端点与代码核查-83178afcb6f8c907.json'
    check(sha(log)=='a80a650fef544105f20652420a47eb78098a7c0141a884865ace76f517fecd73','evidence')
    ratio={'CENN':Decimal(25),'OPTT':Decimal('6.6')}
    check({r['prior_symbol'] for r in read(log)['rows'] if r['status']=='residual_review'}==set(ratio),'scope')
    later,=[Path(k) for k in inputs['sources'] if k.endswith('/2026-12-01.csv')]
    check(sha(later)==inputs['sources'][str(later)],'quote')
    with later.open(encoding='utf-8-sig') as f:
        closing={r['ticker']:Decimal(r['close']) for r in csv.DictReader(f) if r['ticker'] in ratio}
    m=read(O/'02_标准化数据/stocks'/V/'manifest.json')
    earlier,=[Path(p) for p in m['files'] if 'year=2026/' in p]
    check(sha(earlier)==m['files'][str(earlier)],'prior')
    with connect() as db:
        original=db.execute("select ticker,close from read_parquet(?,hive_partitioning=false) where date='2026-12-01' and ticker in ('CENN','OPTT')",[str(earlier)]).fetchall()
    check(len(original)==len(closing)==len(ratio)==2,'endpoints')
    metrics={}
    for t,x in original:
        delta=abs(Decimal(x)*ratio[t]-closing[t])
        # Scenario only. The published three-place grid does not establish the underlying rounding rule.
        grid=Decimal('0.0005')*(1+ratio[t])
        metrics[t]=dict(ratio=str(ratio[t]),absolute_difference=str(delta),inside_hypothetical_grid=delta<=grid,verified_price=False)
    return dict(script=sha(SCRIPT),external=proofs,inputs=[sha(source),sha(log),sha(earlier),sha(later)],price_review=metrics,
                identity_event=dict(old='NXTC',new='AVRX',effective='2026-12-14',event='change of control, one for three',continuity='hold'),
                limits='原件支持事件或比例。仅检验三位小数四舍五入假设是否可解释端点差异，不证明成交价。新旧身份继续分别保留。',corrections=0,formal=False)


if __name__=='__main__':
    guard(BASE)
    with external_output_lock(M/'V3.0当期输入.lock'):
        evidence=review()
        file=BASE/('独立事件原件核对-'+sha(SCRIPT)[:16]+'.json')
        if not file.exists():write(file,evidence)
        check(read(file)==evidence,'readback')
        print(file,sha(file),evidence['price_review'])
