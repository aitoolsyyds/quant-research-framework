"""Reconstruct all revised counts from previous windows plus rank and roster changes."""
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,guard,check,sha,read,write,external_output_lock
from trial_v32 import task_check,record,bind,csvfile
from verify_trial_v32 import rows
from qualified_windows_v321 import OLD,REPORT,BRIDGE,BASE
from terminal_docs_v32 import RAW,verify_doc
from filing_history import clean
from normalize import connect

CODE=Path(__file__).resolve()
OUT=REPORT.parent/('独立复核-'+sha(CODE)[:12])
RESULT=OUT/'复验.json'
KEYS='missing zero_volume bad_open bad_volume large_diff two_refs has_end_event'.split()


def flags(x,y,za,zb,oa,ob,va,vb,ca,cb,e):
    return [x!='ONE_KEY' or y!='ONE_KEY',bool(za or zb),bool(oa or ob),bool(va or vb),
            ca==3 or cb==3,ca in (1,2,3) and cb in (1,2,3),(e or 0)>0]


def audit(db,pins):
    edits=[]
    total=Counter()
    for yr,h in read(REPORT)['parts'].items():
        for meta,files in [(REPORT,['changed','excluded','newmatrix']),(OLD,['同池对照'])]:
            part=meta.parent/yr/'回执.json'
            bind(part,read(meta)['parts'][yr],pins)
            check(not read(part)['returns_read'],'sealed')
            for name in files:
                f=name+'.parquet'
                db.read_parquet(bind(part.parent/f,read(part)['files'][f],pins)).create_view(name,replace=True)
        def collect(table):
            d=db.execute('select * from '+table)
            names=[c[0] for c in d.description]
            z=[dict(zip(names,r)) for r in d.fetchall()]
            mapping={(r['branch'],r['signal_day'],r['horizon']):r for r in z}
            check(len(mapping)==len(z),'key')
            return mapping
        target=collect('同池对照')
        observed=collect('newmatrix')
        for key in target:total['windows']+=1
        for freq,day,n,reason,segment,sid,start,stop,*z in db.execute('select * from excluded').fetchall():
            for b in (['up','down'] if freq=='short' else ['cm','cg','eq']):
                r=target[b,day,n]
                r['scored']-=1
                for k,v in zip(KEYS,flags(*z)):r[k]-=v
            total['removed']+=1
        for freq,day,n,reason,segment,b,sid,before,after,start,stop,*z in db.execute('select * from changed').fetchall():
            r=target[b,day,n]
            sign=int(bool(after and after<=20))-int(before<=20)
            r['seats']+=sign
            checks=flags(*z)
            for k,v in zip(KEYS,checks):r['top_'+k]+=sign*v
            if sign==1:
                total['enter']+=1
                if any(checks[:4]):
                    name=BASE/yr/('每日诊断.parquet' if freq=='short' else '月末诊断.parquet')
                    if str(name) not in pins:
                        bind(name,read(REPORT.parent/yr/'回执.json')['pins'][str(name)],pins)
                    (symbol,),=db.execute("select ticker_hint from read_parquet(?) where d=? and sid=?",[str(name),str(day),'SHARADAR:'+str(sid)]).fetchall()
                    cause='端点或开盘量价待核，禁止替补或改日'
                    if z[2] or z[3]:cause='零量，成交能力待核'
                    if sid==196415 and symbol=='ELYS' and str(start)<'2023-10-17'<str(stop) and z[1]=='ABSENT':
                        cause='退出前已暂停 Nasdaq 交易，禁止补昨价或拼接场外。终止对价与可变现性待证'
                    edits.append([b,day,n,'SHARADAR:'+str(sid),symbol,before,after,start,stop,*z[:4],cause])
        check(target==observed,'arithmetic '+yr)
    check(total==Counter(windows=23712,removed=read(REPORT)['changes'][0],enter=read(REPORT)['changes'][2]),'sum')
    return dict(total),sorted(edits)


def main():
    task_check()
    guard(OUT)
    pins={}
    bind(REPORT,'3725d9b8107d5e3823ef14b2ffd403b4d17545183060e12b1eabb3a86812ccb7',pins)
    check(not read(REPORT)['authority_to_open'] and not read(REPORT)['returns_read'],'sealed')
    rel='1080319/000101738623000337/elys_2023oct16-8k.htm'
    bind(RAW/rel,'7f9d5df2691f010540c73d187a020a3cf8eb6b989a96a83704ed65c75b271358',pins)
    sec=verify_doc(rel)
    text=clean((RAW/rel).read_text(errors='replace'))
    check('suspend trading' in text and 'effective at the open of business on October 17, 2023' in text,'source')
    with connect() as db:totals,edits=audit(db,pins)
    with TemporaryDirectory(dir=REPORT.parent) as td:
        tmp=Path(td)/'out'
        tmp.mkdir()
        path=tmp/'新增席位端点异常.csv'
        csvfile(path,['分支 信号日 期限 永久编号 代码 原名次 现名次 入场 退出 入场记录 退出记录 入场零量 退出零量 处理'.split(),*edits])
        doc=dict(code=sha(CODE),pins=pins,totals=totals,files={path.name:sha(path)},sec=sec,formal=False,
          returns_read=False,labels_released=False,scope='比较原矩阵逐字段增减，保留补入前20的全部缺键、零量与开盘异常。未验证实际成交或回报。')
        write(tmp/RESULT.name,doc)
        if not OUT.exists():tmp.rename(OUT)
        check(read(RESULT)==doc and sha(OUT/path.name)==doc['files'][path.name],'readback')
        record('04',RESULT)
        print(RESULT,sha(RESULT),totals)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
