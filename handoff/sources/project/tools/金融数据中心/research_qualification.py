"""Point-in-time evidence patch over the frozen model. Never grant eligibility or modify raw quotes."""
import csv,gzip,struct
from collections import Counter,defaultdict
from datetime import datetime
from pathlib import Path
from zipfile import ZipFile
from xml.etree import ElementTree as ET
from center import M,V,guard,check,read,sha,external_output_lock
from evidence import save_new
from governance import WORK,RULE,PLAN
from normalize import connect
from settlement_index import REM
from security_sources import BRANCH
from research_span import CAL,FILES,MASTER
from research_venue import MATRIX,lookup,PACKAGE,numeric
from research_route import REPORT as ROUTE,VENUE,AXIS,VERSION,POLICY as BASE
from window_exceptions import OUT as OLD,REG,RAW,DOCS
from review_amounts import clean

SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
REPORT=OUT/'资格修正候选.json'
POLICY=dict(BASE,目标='逐项建立历史市场候选更正和身份、停牌、首个交易日限制。覆盖旧名单以外的新增候选和两版共同缺失日。',
 输入='冻结矩阵、独立证券历史区间、主档、申报原件、交易所与FINRA报送，核实原始时区和接收记录。',
 范围='旧入选冲突、新版Nasdaq候选和TNT首日。仅候选研究分层，不发布，不删行。',
 判断规则='上市、停牌、发行人、市场、报价和时间分别保留。无交易不证明不挂牌，末日后新旧代码不可直接连续。已知转板前按旧市场标记；资料晚到只能事后核查。',
 输出='按证券、频率、观察和资格日记录原状态、市场候选值、限制、受影响阶段、原件证据及撤销依据。',
 独立验收='从原日历和供应商首末期重建键集，用旧矩阵及核对时钟的输出分别查原键。逐份查交易所记录和SEC归档。有效期与当时可用时间不合并。',
 修复方法='保留GM原键并加市场修正，其他证券逐项标记，历史输入按原版可回退。正式权益、用途资格与价格仍需独立验收。')
PINS={ROUTE:'7036b93e3970bad9172314253782919aae35c6b25c75b0d1623e512622ca24f5',
 REM/'removal.parquet':'1ad226a3736e49ff7c6b91c0aefd8f45afacd51a48c364290882b482eb5de74b',
 OLD/'原件核查.json':'1f6640f893d16aa2955a49b54f518ba69d99b2939ada455d2397e2f3ba39ef18',
 REG/'独立核对1.json':'97c34fa3e93fe39dfa272583133e04d3e064cbeb0f175bdea41c25f648203b12'}
IM='1489161/000127956915001226/'
def sources():
    route=read(ROUTE);v=read(VENUE)
    pins={**{str(k):h for k,h in PINS.items()},**v['source'],**route['source']}
    check(all(sha(Path(p))==h for p,h in pins.items()),'原始文件')
    for p in [MASTER,FILES/'periods.parquet']:
        check(sha(p)==read(FILES/'区间.json')['files'][p.name],'身份')
        pins[str(p)]=sha(p)
    def document(r,h):
        p=RAW/r;rec=p.with_suffix(p.suffix+'.json');m=read(rec)
        check(m['url']=='https://www.sec.gov/Archives/edgar/data/'+r and sha(p)==m['sha256']==h and m['bytes']==p.stat().st_size,'原件身份')
        pins[str(p)]=h;pins[str(rec)]=sha(rec)
        return clean(p.read_text(errors='replace'))
    idx=document(IM+'0001279569-15-001226-index.htm','dbba4a9793d75eb610755ab1512dbc4c6bd09a2dbcb09e47a3de5488a59c94e5')
    main=document(IM+'imris6k.htm','95b380d233e023f819365e80e673aaf6550815b341df17907b06a38e60bd37d0')
    note=document(IM+'ex991.htm','d7736c51e43b7d43792320cf5b80118c132a7d62b7025e6c5f9ba8587adb17d4')
    check('ex991.htm EX-99.1' in idx and 'Notice of Delisting' in main and 'NASDAQ: IMRS' in note and
          'will be suspended at the opening of business on June 4, 2015' in note,'暂停通知')
    with ZipFile(PACKAGE) as z:
        im=[list(r) for r in lookup(z,1489161) if r[3] in (IM+'imris6k.htm','1489161/000135445715000129/xslF25X02/primary_doc.xml')]
    check(sorted((x[0],x[1]) for x in im)==[('2015-06-09','6-K'),('2015-07-23','25-NSE')],'接收钟')
    with connect() as db:
        q=db.execute
        row,=q("""select source,source_sha256,issuer_file_number from read_parquet(?) where issuer_cik='0001489161'
              and exchange_cik='0001354457' and class_text='Common stock' and accession='0001354457-15-000129'""",[str(REM/'removal.parquet')]).fetchall()
        f=BRANCH/row[0];check(sha(f)==row[1],'通知原件');pins[str(f)]=row[1]
        xml=ET.parse(f)
        check(xml.findtext('issuer/cik')=='0001489161' and xml.findtext('issuer/fileNumber')==row[2]=='001-34975'
             and xml.findtext('descriptionClassSecurity')=='Common stock','证券类别')
        ids=q("""select ticker,issuer_hint,lo,hi from read_parquet(?) where permaticker in ('108054','122006') order by 1""",[str(MASTER)]).fetchall()
        check(len(ids)==2 and ids[0][1]=='CIK:0001021772' and ids[0][3]<ids[1][2] and ids[1][1]=='CIK:0001489161','旧同代码')
        gm=q("""select valid_from,valid_to,exchange_hint,known_from from read_parquet(?) where security_id='SHARADAR:193197'
            order by valid_from""",[str(FILES/'periods.parquet')]).fetchall()
        check(gm[0][1:]==('2026-11-17','NYSE','') and gm[1][0]==gm[0][1] and gm[1][2]=='NASDAQ','转板区间')
    docs={}
    for code in ['SVA','FIGR']:
        rel,*terms=DOCS[code];item=read(OLD/'原件核查.json')['documents'][code]
        text=document(rel,item['source']['sha256'])
        check(all(x.lower() in text.lower() for x in terms),'原文 '+code)
        docs[code]=item['ref']
    t=read(REG/'独立核对1.json')['removed']
    check(t['missing_in_both']==['2021-09-09'] and t['identity']=='SHARADAR:636144' and t['outside_halt']==['2021-09-21'],'停牌边界')
    for item in t['official']['docs'].values():
        p=Path(item['source']['path']);check(sha(p)==item['source']['sha256'],'证书');pins[str(p)]=sha(p)
    return pins,dict(imris=im,aliases=[list(x) for x in ids],documents=docs,gm=[list(x) for x in gm],tnt=t['missing_in_current'])
def status(sid,obs,day,entry):
    if sid==193197:return 'NYSE','WRONG_VENUE','RECHECK_CROSS_SECTION'
    if sid==108054:return 'NASDAQ','IMRS_NOT_SAME_AS_122006','SUSPENSION_AT_ENTRY_REVIEW' if entry>='2015-06-04' else 'CHECK_CLASS_AND_CLOCK'
    if sid==190418:return None,'SUSPENDED','NO_TRADE_INFERENCE'
    if sid==645208:return 'NASDAQ','FIRST_LISTED_DAY','NO_PRELIST_OBSERVATION'
    check(sid==636144,'其他证券')
    return None,'MISSING_BOTH' if day=='2021-09-09' else 'HALT_BOUNDARY' if day=='2021-09-21' else 'MISSING_CURRENT','NO_PRICE_PATCH'
def proposed():
    pins,proof=sources()
    with gzip.open(CAL,'rt') as f:cal=[r['session_date'] for r in csv.DictReader(f)]
    obs=[d for d in cal if '2015'<=d[:4]<='2025']
    ends=set({d[:7]:d for d in obs}.values());nxt=dict(zip(cal,cal[1:]))
    bounds={193197:(obs[0],nxt[obs[-1]]),108054:(obs[0],'2015-06-03'),190418:('2019-02-25',nxt[obs[-1]]),
            645208:('2025-09-11','2025-09-11'),636144:('2021-09-09','2021-09-21')}
    expected={(s,f,d,e) for s,(lo,hi) in bounds.items() for f,keys in [('day',obs),('month',sorted(ends))] for d in keys
             for e in [d if f=='month' else nxt[d]] if lo<=e<=hi}
    old={tuple(r[:4]):r[4:8] for r in read(VENUE)['observations'] if r[8]!='OTHER_VENUE_OR_SCOPE'}
    extra=(636144,'day','2021-09-08','2021-09-09')
    check(expected==set(old)|{extra} and extra not in old and len(expected)==4825,'资格键')
    flags={}
    for year,files in read(MATRIX/'依据.json')['matrix'].items():
        entries=read(Path(files['index']['path']));width=21052;count=len(entries['appointments'])
        with ZipFile(files['array']['path']) as z:
            syms=struct.unpack('<21052q',numeric(z,'native','<i8',(width,),width*8))
            states=numeric(z,'state','|u1',(count,width),count*width)
            reasons=numeric(z,'reason','|u1',(count,width),count*width)
        cols={sid:col for col,sid in enumerate(syms) if sid in bounds}
        check(set(cols)==set(bounds)-{108054},'旧轴')
        for j,row in enumerate(entries['appointments']):
            d=row['observation_session'];e=row['decision_session']
            dec={v:k for k,v in entries['reason_codes_by_decision_date'][e].items()}
            for sid,col in cols.items():
                off=j*width+col
                for f,x in [('day',d),('month',e)]:
                    key=sid,f,x,e
                    if key in expected:flags[key]=[states[off],dec[reasons[off]]]
    rows=[];stats=Counter()
    for key in sorted(expected):
        sid,f,d,e=key
        if key==extra:old[key]=flags[key]+['OUTSIDE','NO_MASTER']
        check(old[key][:2]==flags.get(key,[None,'ABSENT_FROM_OLD_AXIS']) and (f=='month' or nxt[d]==e),'原状态复核')
        venue,reason,action=status(sid,d,e,nxt[e])
        rows.append([*key,nxt[e],*old[key],venue,reason,action,None,False])
        stats[reason]+=1
    check(stats['WRONG_VENUE']==2898 and stats['MISSING_BOTH']==1 and
          sum(r[11]=='SUSPENSION_AT_ENTRY_REVIEW' for r in rows)==1 and
          [x[2:5] for x in rows if x[0]==645208]==[['2025-09-10','2025-09-11','2025-09-12']],'边界')
    return dict(program=sha(SCRIPT),policy=POLICY,manual=VERSION,plan=sha(PLAN),snapshot=V,rule=RULE,source=pins,
        proof=proof,counts=dict(stats),columns=['id','clock','observation','decision','next_session','old_state','old_reason','old_venue_hint',
        'new_venue_hint','market_candidate','issue','restriction','historical_vendor_known_at','use_allowed'],rows=rows,
        status='REVIEW_ONLY',rollback='按冻结输入回读原资格。不得从该层静默放行。',applied=0,eligible=False)
if __name__=='__main__':
    with external_output_lock(M/'金融中心研究范围.lock'):
        guard(OUT,4<<30)
        r=proposed()
        OUT.mkdir(parents=True,exist_ok=True)
        print(REPORT,save_new(REPORT,r),r['counts'])
