"""Compare displayed historical seats to the immediately preceding class review, with no price or payoff joins."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,guard,check,sha,read,write,external_output_lock
from trial_v32 import task_check,record,bind,csvfile
from verify_trial_v32 import rows
from qualified_panel_v321 import PRIOR,REPORT,LABELS
from verify_qualified_panel_v321 import AUDIT
from verify_qualified_windows_v321 import RESULT
from terminal_docs_v32 import RAW,verify_doc
from filing_history import clean
from normalize import connect

CODE=Path(__file__).resolve()
OUT=REPORT.parent/('较上一版-'+sha(CODE)[:12])
PROOF=OUT/'逐席变化.json'


def leaders(db,panel,name,pins):
    paths=[]
    for year in range(2015,2026):
        key=f'{year}{name}.parquet'
        paths.append(bind(panel.parent/key,read(panel)['files'][key],pins))
    fields=['m','g','eq'] if name=='月末' else ['up','down']
    data={}
    for k in fields:
        result=db.execute(f"""select d,{k}_rank,sid,ticker_hint from read_parquet(?) where {k}_rank<=20""",[paths]).fetchall()
        for day,pos,sid,ticker in result:
            key=(day,k,pos)
            check(key not in data and sid and 1<=pos<=20,'duplicate')
            data[key]=(sid,ticker)
    return data


def main():
    task_check()
    guard(OUT)
    pins={}
    for file,h in [(PRIOR,'c5520c1f2d6e27b5b33009984006194b582ade9cc527194a9c81e711c4cf8c19'),
                   (REPORT,'4d2cc499335bfd0c168d72c271ec2d0afad161b985b45ac522108c7d33a349f3'),
                   (AUDIT,'c8b6b09b1954678c0115827b6a68eda447d0a38fd98c7e2957df3792b169f202'),
                   (RESULT,'0880efc888eeb123d69af7bdd2d56a70f1c26a53223c4325670ee0814431cdb4')]:
        bind(file,h,pins)
        check(not read(file)['returns_read'] and not read(file)['formal'],'seal')
    k='新增席位端点异常.csv'
    f=RESULT.parent/k
    bind(f,read(RESULT)['files'][k],pins)
    gaps=rows(f)
    sprt,=[row for row in gaps if row['永久编号']=='SHARADAR:196105']
    check(sprt['代码']=='SPRT' and sprt['入场']<'2021-09-14'<sprt['退出'] and sprt['退出记录']=='ABSENT','SPRT')
    rel='1104855/000119312521272911/d225961d8k.htm'
    sec=verify_doc(rel)
    bind(RAW/rel,'39a2ebff8995a1802530aad4fda48379e14757057599ae9174c7333a6dd811d1',pins)
    s=clean((RAW/rel).read_text(errors='replace'))
    check(all(t in s for t in ['SUPPORT.COM, INC.', 'each share of common stock','converted into the right to receive 0.115 shares',
          'of Class A Common Stock, par value $0.0001, of Greenidge','ticker symbol “SPRT” on NASDAQ, was suspended after the close of trading on NASDAQ on September 14, 2021.']),'SEC terms')
    changes=[]
    summary={}
    with connect() as db:
        for name in ['月末','每日']:
            old=leaders(db,PRIOR,name,pins)
            new=leaders(db,REPORT,name,pins)
            check(old.keys()==new.keys(),'seats')
            after={(d,b,s) for (d,b,j),(s,t) in new.items()}
            before={(d,b,s) for (d,b,j),(s,t) in old.items()}
            for key in sorted(old):
                d,b,j=key
                a,t=old[key]
                c,u=new[key]
                if a!=c:changes.append([d,LABELS[b],j,a,t,c,u,int((d,b,a) not in after),int((d,b,c) not in before)])
            for b in {k[1] for k in old}:
                diff=[r for r in changes if r[1]==LABELS[b]]
                n=sum(r[7] for r in diff)
                check(n==sum(r[8] for r in diff),'reconcile')
                summary[LABELS[b]]=[sum(k[1]==b for k in old),len(diff),n,len({r[0] for r in diff if r[7]})]
    with TemporaryDirectory(dir=OUT.parent) as td:
        folder=Path(td)/'out'
        folder.mkdir()
        f=folder/'前20逐席差异.csv'
        csvfile(f,['日期 榜单 名次 旧编号 旧代码 新编号 新代码 旧股离榜 新股入榜'.split(),*changes])
        doc=dict(code=sha(CODE),pins=pins,files={f.name:sha(f)},columns=['席位','同名次换股含榜内移动','成员替换','成员变化期数'],summary=summary,
          missing=sprt,source=sec,source_url='https://www.sec.gov/Archives/edgar/data/'+rel,
          disposition='2021-09-14 收盘后停牌。合并条款 1 股对应 0.115 股 Greenidge A 类股权利。零股、到账和可变现性未验。保留原退出缺口。',
          formal=False,labels_released=False,returns_read=False,scope='与上版类别重排对照，五张展示榜，不含交集内两个分项。')
        write(folder/PROOF.name,doc)
        if not OUT.exists():folder.rename(OUT)
        check(read(PROOF)==doc and sha(OUT/f.name)==doc['files'][f.name],'readback')
        record('05',PROOF)
        print(PROOF,sha(PROOF),summary)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
