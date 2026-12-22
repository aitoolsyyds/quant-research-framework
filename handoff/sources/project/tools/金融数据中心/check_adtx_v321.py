"""ADTX share-basis audit on the historical reversal screen. No revaluation or return access."""
from zero_cap_v321 import M,O,Path,sha,read,write,check,guard,bind,connect,TemporaryDirectory,external_output_lock,task_check,record,REPORT as ZERO
from registration_pool_v32 import PACKAGE,ZipFile,verify_doc,clean,RAW
from verify_fy_replay_v321 import SAMPLE
from verify_trial_v32 import rows
from fractions import Fraction as F
import json
CODE=Path(__file__).resolve()
OUT=ZERO.parent/('股数证据-'+sha(CODE)[:12])
REPORT=OUT/'拆并核对.json'
DOCS=["1726711/000121390024070700/ea0211509-10q_aditxtinc.htm","1726711/000121390024099697/ea0220737-10q_aditxt.htm"]
def run(db):
    task_check()
    pins={}
    bind(ZERO,'ea23cb33c9487fbea127a2dfa92bb060fdd5252f3820ae1f948b999163b1c9d5',pins)
    check(not read(ZERO)['returns_read'],'sealed')
    prior=read(ZERO)
    f=ZERO.parent/'零市值逐日.csv'
    bind(f,prior['files'][f.name],pins)
    data=rows(f)
    hits=[]
    low=0
    for r in data:
        x,y=map(F,[r['原包起价'],r['原包末价']])
        check(F(r['原包市值百万美元'])==0 and min(x,y,F(r['起日量']),F(r['末日量']),F(r['未调整末价']))>0,'price')
        check(abs(F(r['ROC10'].lstrip("'"))*x-100*(y-x))<x/F(10000000),'ROC')
        if F(r['基本股数'])==0:hits.append(r)
        else:
            check(0<y*F(r['基本股数'])*F(r['股份系数'])<50000,'rounding range')
            low+=int(r['反转名次'])<=20
    check(len(data)==53 and low==37 and len(hits)==12 and sum(int(r['反转名次'])<=20 for r in hits)==9,'split')
    check({(r['永久ID'],r['代码'],r['ART日期'],r['ART更新']) for r in hits}=={('SHARADAR:631604','ADTX','2024-08-19','2026-05-20')},'trace')
    for key in ['tickers','actions','descriptions']:
        p=O/'02_标准化数据'/key/'20261213-r1/manifest.json'
        bind(p,prior['pins'][str(p)],pins)
        db.read_parquet([bind(Path(p),h,pins) for p,h in read(p)['files'].items()]).create_view(key)
    q=db.execute
    check(q("""select count(*) from tickers where "table"='stocks' and ticker='ADTX'
      and permaticker='631604' and secfilings like '%CIK=0001726711'""").fetchall()==[(1,)],'identity')
    check(q("select count(*) from descriptions where indicator='sharesbas' and description like '%after adjustment for stock splits%'").fetchall()==[(1,)],'units')
    bind(PACKAGE,'6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31',pins)
    fact,=[Path(p) for p in read(SAMPLE)['pins'] if p.endswith('/companyfacts.zip')]
    bind(fact,'5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e',pins)
    proof=[]
    with ZipFile(PACKAGE) as z,ZipFile(fact) as zf:
        j=json.loads(z.read('CIK0001726711.json'))['filings']['recent']
        facts=json.loads(zf.read('CIK0001726711.json'))['facts']['dei']['EntityCommonStockSharesOutstanding']['units']['shares']
        for i,rel in enumerate(DOCS):
            f=RAW/rel
            d=verify_doc(rel)
            bind(f,['c0271fa3cf16165efce3b7951587645de54c6840a7569e9036ce6e863bef060e','3df2380fbd195e5fdfadb1bbdbe9d588b51b56c305d89be08d792ac085092b5b'][i],pins)
            bind(f.with_suffix('.htm.json'),d['receipt'],pins)
            _,a,doc=rel.split('/')
            acc=a[:10]+'-'+a[10:12]+'-'+a[12:]
            pos=j['accessionNumber'].index(acc)
            r,=[x for x in facts if x['accn']==acc]
            check(j['primaryDocument'][pos]==doc and j['form'][pos]==r['form']=='10-Q' and r['filed']==j['filingDate'][pos],'filing')
            body=clean(f.read_text(errors='replace'))
            check(f"{r['val']:,} shares of common stock" in body and r['val']==[3602861,14234210][i],'amount')
            if i:check('On October 2, 2024, the Company effectuated a 1 for 40 reverse stock split' in body,'event')
            proof.append(dict(accepted=j['acceptanceDateTime'][pos],url='https://www.sec.gov/Archives/edgar/data/'+rel,shares=r,**d))
    splits=q("select date,value from actions where ticker='ADTX' and action='split' and date>'2024-08-16' and date<='2026-05-20' order by 1").fetchall()
    check(len(splits)==5 and splits[0]==('2024-10-02','0.025'),'vendor')
    n=F(proof[0]['shares']['val'])
    chain=[]
    for date,ratio in splits:
        n*=F(ratio)
        chain.append(dict(date=date,vendor_ratio=ratio,adjusted_equivalent=float(n)))
    check(0<n<F(1,2) and all(splits[0][0]<x['信号日']<=x['截止交易日']<splits[1][0] and
        x['截止交易日']+'T21:00:01.000Z'<proof[1]['accepted'] for x in hits),'late or split')
    return dict(grade='C',formal=False,returns_read=False,code=sha(CODE),pins=pins,proof=proof,chain=chain,
        total=53,zero_shares=12,top20=46,top20_nonzero_shares=low,top20_zero_shares=9,
        scope='原始披露股数为正。按供应商至 2026-05 的五次合股系数事后折算，整数舍入可解释零股数。仅首次于本轮对照原件，后四次为事后线索。第二份申报晚于 12 次截止，禁止补入。不能据旧股数推断当时市值、成交能力或方法表现。')
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db:
        doc=run(db)
        OUT.mkdir(exist_ok=True)
        if not REPORT.exists():write(REPORT,doc)
        check(read(REPORT)==doc,'record')
        record('05',REPORT)
        print(REPORT.name,OUT.name,sha(REPORT),doc['chain'])
