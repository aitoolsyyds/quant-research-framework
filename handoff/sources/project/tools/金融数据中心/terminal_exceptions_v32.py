"""Manual exception locators against two independent text extractions from each SEC primary."""
from terminal_clauses_v32 import OUT as ARC,REPORT as ORIGINAL,compact,clean,Text,RAW,verify_doc
from center import M,sha,guard,write,read,external_output_lock,check
from trial_v32 import task_check,csvfile,record
from normalize import connect
from pathlib import Path
from tempfile import TemporaryDirectory
from decimal import Decimal
from collections import Counter
SCRIPT=Path(__file__).resolve()
OUT=ARC/('例外-'+sha(SCRIPT)[:12])
REPORT=OUT/'例外复核.json'
MARK={
 'HDP':('1.305','换股比例有插入语','right to receive 1.305','shares of the common stock'),
 'CEMP':(None,'反向拆股和合并并存，核对交易双方','5-to-1 reverse stock split','approximately 0.0229 shares'),
 'GORV':(None,'资产出售，不能视作逐股支付','asset purchase agreement'),
 'HPJ':(None,'核对合并协议及现金条款','on october 31, 2019, the merger was completed'),
 'IPAS':('1.17','换股及零股现金另查','1.17 shares of pareteum common stock','together with cash'),
 'OPOF':('1.14','可选换股，不能当作默认分配','at the election of the holder','1.14 shares of common stock','townebank'),
 'TRHC':(None,'核对合并协议及现金条款','tabula rasa healthcare','locke buyer'),
 'RSVAU':(None,'单位组合与普通股需区分','legacy enovix common stock','right to receive a number of shares'),
 'XCRA':('0.2109','现金及换股分别核对','$9.00 in cash','0.2109 of a validly issued','share of common stock of cohu'),
 'GNCMA_0.2':('0.20','优先股部分','0.20 shares','series a cumulative redeemable preferred stock'),
 'GNCMA_0.63':('0.63','A类普通股部分','0.63 shares',"class a common stock"),
 'VLDR':('0.8204','换股比例有插入语','right to receive 0.8204','exchange ratio'),
 'DSCI':(None,'条款引述另份合并协议','merger consideration (as defined in the merger agreement)'),
 'SIAL':(None,'披露收购完成，需另查每股价款','completed its acquisition of sigma-aldrich'),
 'OMED':(None,'存托凭证、换股及额外权利需拆开核实','american depositary shares','one contingent value right'),
 'ROKU':('0.9799','核对换入股份类别','right to receive (i) 0.9799','of a share of class a common stock'),
 'TTNP':(None,'核对换入股数，不能假定一比一','automatically converted into ordinary shares of black titan'),
 'AMTI':('0.1331','换股比例及零股处置','equal to 0.1331','no fractional shares'),
 'ASCMA':(None,'破产程序，需查权益处置','chapter 11 of title 11'),
 'IPXL':('1','换股用文字表示一股','one fully paid and nonassessable share of class a common stock of new amneal'),
 'KBAL':('0.1301','现金及换股分别核对','$9.00','0.1301 of a validly issued','share of hni common stock'),
 'KERX':('0.37433','换股比例有插入语','right to receive 0.37433','akebia shares'),
 'RNET':('0.1845','换股比例有插入语','right to receive 0.1845','shares of viasat common stock')}
def review(db):
    check(sha(ORIGINAL)=='cc7e2ced78ede653212fc8820730062606dce3bf4ccea52895e1b030f3f98227','baseline')
    doc=read(ORIGINAL)
    for key,alias in [('原件条款定位','legs'),('处置范围','issues')]:
        f=ARC/(key+'.parquet')
        check(sha(f)==doc['files'][f.name],'inputs')
        db.read_parquet(str(f)).create_view(alias)
    data=[];counts=Counter()
    for t,sid,n,kind,v,acc,rel in db.execute("""select ticker,sid,priority,leg,vendor_value,acc,rel from legs
      join issues using(sid) where legs.evidence<>'TOKEN_BOTH' order by sid,acc,leg,vendor_value""").fetchall():
        key=t if t!='GNCMA' else t+'_'+v
        expected,reason,*tokens=MARK[key]
        counts[key]+=1
        m=verify_doc(rel)
        check(all(doc['coverage'][rel][k]==x for k,x in m.items()),'file')
        raw=(RAW/rel).read_text(errors='replace')
        alt=Text();alt.feed(raw);alt.close()
        a,b=compact(clean(raw)),compact(' '.join(alt.items))
        pos=[]
        for token in tokens:
            check(token in a and token in b,key+' '+token)
            pos.append([a.index(token),b.index(token),len(token)])
        if expected:
            check(kind.endswith('stock') and Decimal(expected)==Decimal(v),'numeric')
            check(any(expected in x for x in tokens) or (t=='IPXL' and 'one fully paid' in tokens[0]),'number anchor')
        data.append(dict(ticker=t,sid=sid,priority=n,action=kind,source_value=v,accession=acc,path=rel,
              marker=expected,reason=reason,positions=pos,actual_payment=None,eligible=False))
    check(set(counts)==set(MARK) and len(data)==24 and len({r['sid'] for r in data})==22,'all cases')
    return data

def run():
    with external_output_lock(M/'V3.2.lock'),connect() as db:
        task_check()
        guard(OUT,2<<30)
        cases=review(db)
        with TemporaryDirectory(dir=ARC) as t:
            td=Path(t)
            f=td/'条款例外.csv'
            csvfile(f,[['主档代码线索','永久号','申报号','公司行动','供应商值','可定位的换股数值','待核','申报原件']]+
               [[r[k] for k in ['ticker','sid','accession','action','source_value','marker','reason']]
               +['https://www.sec.gov/Archives/edgar/data/'+r['path']] for r in cases])
            out=dict(version=sha(SCRIPT),input=sha(ORIGINAL),rows=cases,files={f.name:sha(f)},verified_payments=0,
                     returns_read=False,eligible=False,scope='只核对原文位置。数字相同不代表完整对价或实际支付。')
            if not OUT.exists():
                write(td/REPORT.name,out)
                td.rename(OUT)
        check(read(REPORT)==out and sha(OUT/f.name)==out['files'][f.name],'replay')
        record('04',REPORT)
        print(REPORT,sha(REPORT),len(cases),sum(r['marker'] is not None for r in cases))
if __name__=='__main__':run()
