"""Reconstruct changed venue chains from two vintages. Keep old decisions and newly discovered candidates."""
from pathlib import Path
from collections import Counter,defaultdict
from zipfile import ZipFile
import struct,sys,re,json,gzip,csv
from center import M,O,V,guard,sha,read,check,external_output_lock
from governance import PLAN,WORK,RULE
from normalize import connect
from key_clock_alignment import numeric,OUT as MATRIX,CAL
from research_panel_check import PROOF
from research_panel import RESULT,OUT as PANEL,AXIS,VERSION,POLICY as BASE
from symbol_sources import archives
from key_clock_prices import unpack
from nasdaq_status import OUT as STATUS
from sec_snapshot import PACKAGE,RECEIPT
from filing_history import fetch
from evidence import save_new
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
REPORT=OUT/'交易所版本与追溯影响.json'
POLICY=dict(BASE,目标='检查新版交易所事件对旧样本的追溯影响，发现可能漏选与可能误入。补充证券角色的版本差异。',
 范围='全量两版股票主档与转板原始行。按证券号比较全链。仅在交易所、交易所链、主档有无或首末报价区间有实质变化时展开研究日期。',
 判断规则='按交易所日期前后区分from与to。与首末区间先后关系冲突需复核。新入主档的历史记录保留候选，不自动入池。证券市场证据与可用时间分别保留。',
 输入='旧资格全矩阵、两版原始公司行动和股票主档、独立发行人申报和交易所日表。',
 输出='主档及每条行动行号、跨版本差异、旧资格理由与受影响观察键。原始名单不改，另存资格疑点及修订建议。',
 业务边界='事后已知转板不代表研究时点已知，历史入池争议保留单独复核。计划事件不能代替实际事件。不按现行代码拼接旧公司。',
 独立验收='核实旧矩阵状态与观察键。SEC年报、转板申请、实际新增日分开核验。区分缺项、晚入库、未核实身份。',
 修复方法='确定旧名单含非目标市场证券时冻结相关旧输入使用，保留原始数据。先落实变更链和独立凭据，再复核涉及股票池及所有横截面。')
FILES61=["1467858/000119312526432602/d53522d8k.htm","1467858/000119312526463457/d159065d8a12b.htm","1489161/000127956915000623/v399662_20f.htm","1467858/000146785816000255/gm201510k.htm","1467858/000146785826000013/gm-20251231.htm"]
DIGESTS=['5109260072dc597cec7ca715fd4ee42c9c132d2bad74d23cde14662548f38ca2','a29640a222c097b64eb121239acdc91f2fa5384f1d6bf6f7dfe974344449d7ea',
 'b35cedbc8b9fd53db023a22c7e8ce83e0cebc1b0d4491fb93484512df47a5d7b','6601cea6aa38623f20d4857ff0cf83e0ac917b96ba9d6ef72c0754e6a54ee634','dda7914666d989ec920933fce2b1f0a824e36178caf14556232293d30e750ac1']
def lookup(z,cik):
 a=json.loads(z.read(f'CIK{cik:010d}.json'))['filings']
 for r in [a['recent']]+[json.loads(z.read(v['name'])) for v in a['files'] if v['filingTo']>='2014']:
  for i,k in enumerate(r['form']):
   d=r['filingDate'][i];no=r['accessionNumber'][i];f=r['primaryDocument'][i]
   yield (d,k,r['items'][i],str(cik)+'/'+no.replace('-','')+'/'+f,r['acceptanceDateTime'][i])

def proof(refs):
    check(sha(RECEIPT)=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0' and sha(PACKAGE)==read(RECEIPT)['digest'],'SEC归档')
    refs[str(RECEIPT)]=sha(RECEIPT);refs[str(PACKAGE)]=sha(PACKAGE)
    with ZipFile(PACKAGE) as z:
        index={r[3]:r for cik in [1467858,1489161] for r in lookup(z,cik) if r[3] in FILES61}
    patterns=[['Common Stock, $0.01 par value GM New York Stock Exchange','November 17, 2026'],
        ['Common Stock, $0.01 par value The Nasdaq Stock Market LLC','November 16, 2026','November 17, 2026'],
        ['Common Shares, without par value TSX and NASDAQ Global Market','NASDAQ Global Market Exchange under the symbol “IMRS”'],
        ['Common Stock New York Stock Exchange/Toronto Stock Exchange'],['Common Stock, $0.01 par value GM New York Stock Exchange']]
    records=[]
    for rel,digest,terms in zip(FILES61,DIGESTS,patterns,strict=True):
        p=O/'01_原始数据源/SEC/原始申报文件'/rel
        check(sha(p)==digest and rel in index,'SEC原件')
        rec,text=fetch(rel);receipt=p.with_suffix('.htm.json')
        refs[str(p)]=digest;refs[str(receipt)]=sha(receipt)
        records.append(dict(url=rec['url'],archive=list(index[rel]),source=digest,offsets=[text.index(t) for t in terms]))
    doc=STATUS/'2026-11-01.json'
    check(sha(doc)=='9da5b9f2829ce9d0a1dbcf3b1badcc47ae428ccc6e4dcd7cefd2cecb79a96332','交易所锚点')
    status=read(doc);page=status['pages'][4];f=Path(page['file']);refs[str(f)]=sha(f);refs[str(doc)]=sha(doc)
    check(sha(f)==page['sha256'],'交易所原文')
    rows=[r for r in status['records'] if r[3]=='GM']
    check([r[5] for r in rows]==['Anticipated Security Additions','Security Additions']
          and all(r[2:5]==['2026-11-17','GM','General Motors Company Common Stock'] for r in rows),'交易所事件')
    cells=re.findall(r'<td>([^<>]*)</td>',f.read_text())
    for r in rows:
        check(any(cells[i:i+4]==r[2:6] for i,x in enumerate(cells) if x==r[2]),'原行与类别')
    return records,rows
def extract(lane,refs):
    stocks={};moves=defaultdict(list)
    for t in ('tickers','actions'):
        source=archives(t)[lane];refs[source['path']]=source['digest']
        if t=='tickers':
            for i,r in enumerate(unpack(source,t),1):
                if r[0]=='stocks':stocks[int(r[1])]=[r[2],r[4],r[22],r[23],r[6],i]
            ids={v[0]:s for s,v in stocks.items()}
            check(len(ids)==len(stocks),'行情角色代码唯一')
        else:
            for i,(d,k,ticker,name,v,ct,cn) in enumerate(unpack(source,t),1):
                if k in ('exchangefrom','exchangeto') and ticker in ids:moves[ids[ticker]].append([d,k,cn,i])
    return stocks,moves
def signature(items):
    return sorted(x[:3] for x in items)
def venue(master,moves,day):
    if not master:return 'NO_MASTER'
    if day<master[2] or day>master[3]:return 'OUTSIDE'
    pairs=defaultdict(dict)
    for d,k,v,i in moves:
        if k in pairs[d]:return 'CONFLICT'
        pairs[d][k]=v
    if not pairs:return master[1]
    trade=None;previous=None
    for d in sorted(pairs):
        pair=pairs[d]
        if len(pair)!=2 or previous and previous!=pair['exchangefrom']:return 'CONFLICT'
        if trade is None:trade=pair['exchangefrom']
        previous=pair['exchangeto']
        if day>=d:trade=previous
    return trade
def run():
    guard(OUT,4<<30)
    check(sha(PROOF)=='a8443119d221acb24496b770c0fa94dd44cefcf4282f99cb722a06469a618ca4' and
          sha(RESULT)==read(PROOF)['panel'] and sha(AXIS)==read(PROOF)['axis'] and
          sha(MATRIX/'依据.json')=='2a610d54b3d0cbad97c7ef32c71d60fb01f55d2950a7e46687f735332945242c','范围绑定')
    refs={str(p):sha(p) for p in [PROOF,AXIS,RESULT,MATRIX/'依据.json',CAL]}
    filings,rows=proof(refs)
    old,a=extract('base',refs);new,b=extract('snapshot',refs)
    delta={s for s in set(a)|set(b) if signature(a[s])!=signature(b[s])}
    def relevant(x):
        return [x[1],max(x[2],'2015-01-01'),min(x[3],'2026-01-02')] if x else None
    ids=sorted(delta|{s for s in set(old)|set(new) if relevant(old.get(s))!=relevant(new.get(s))})
    check(len(delta)==25 and len(set(new)-set(old))==43 and len(set(old)-set(new))==3,'版本差异')
    matrix=read(MATRIX/'依据.json')['matrix']
    with gzip.open(CAL,'rt') as f:days=[r['session_date'] for r in csv.DictReader(f) if '2015'<=r['session_date'][:4]<='2025']
    month=set({d[:7]:d for d in days}.values())
    records=[];selected=set();info={};stats=Counter();deltas={}
    for sid in ids:
        info[str(sid)]=dict(old=old.get(sid),new=new.get(sid),base=a[sid],snapshot=b[sid],changed_chain=sid in delta)
    for y,files in matrix.items():
        for name in ('array','index'):
            p=Path(files[name]['path']);check(sha(p)==files[name]['sha256'],'原资格');refs[str(p)]=sha(p)
        ix=read(Path(files['index']['path']));n=len(ix['appointments']);w=21052
        with ZipFile(files['array']['path']) as z:
            axis=struct.unpack('<'+str(w)+'q',numeric(z,'native','<i8',(w,),w*8))
            where={v:j for j,v in enumerate(axis)}
            check(set(where)==set(old),'旧候选全轴')
            reason=numeric(z,'reason','|u1',(n,w),n*w)
            state=numeric(z,'state','|u1',(n,w),n*w)
        for j,r in enumerate(ix['appointments']):
            d=r['observation_session'];e=r['decision_session']
            lookup={v:k for k,v in ix['reason_codes_by_decision_date'][e].items()}
            for sid in ids:
                mark=None;why='ABSENT_FROM_OLD_AXIS'
                if sid in where:
                    off=j*w+where[sid];mark=state[off];why=lookup[reason[off]]
                    check((mark==1)==(why=='ELIGIBLE_VENDOR_RECONSTRUCTION'),'资格理由')
                left=venue(old.get(sid),a[sid],e);right=venue(new.get(sid),b[sid],e)
                if right==left or (left in ('NO_MASTER','OUTSIDE') and right in ('NO_MASTER','OUTSIDE')):continue
                status=('GM_MARKET_CONFLICT' if sid==193197 else 'RECHECK_OLD_KEY' if mark==1 else
                        'NEW_NASDAQ_CANDIDATE' if right=='NASDAQ' else 'OTHER_VENUE_OR_SCOPE')
                for freq,obs in [('day',d)]+([('month',e)] if e in month else []):
                    records.append([sid,freq,obs,e,mark,why,left,right,status])
                    if mark==1:selected.add((sid,obs,freq=='month'))
                    stats[status+'_'+freq]+=1
                    deltas.setdefault(str(sid),Counter())[freq]+=1
    paths=[]
    for y,h in read(RESULT)['parts'].items():
        f=PANEL/y/'输入状态.parquet'
        check(sha(f.parent/'摘要.json')==h and read(f.parent/'摘要.json')['file']==sha(f),'专项结果')
        paths.append(str(f))
    with connect() as db:
        db.read_parquet(paths,hive_partitioning=False).create_view('panel')
        actual=set(db.execute("""select id,d,monthly from panel where identity_hint in ('VENUE_REVIEW','NO_MASTER')""").fetchall())
        check(actual<=selected and len(actual)==2906,'冲突覆盖')
        impact=db.execute("""select id,monthly,count(*),countif(a_change=0),countif(b_change=0),
            countif(a_change=0 and b_change=0) from panel where identity_hint in ('VENUE_REVIEW','NO_MASTER') group by all order by 1,2""").fetchall()
        check(not db.execute("""select id from panel where identity_hint='VENUE_REVIEW' and id!=193197 limit 1""").fetchall(),'非GM冲突')
    gm=[r for r in records if r[0]==193197]
    check(len(gm)==2898 and all(v[4]==1 and v[6:8]==['NASDAQ','NYSE'] for v in gm),'GM覆盖')
    check(all(r[4]!=1 and r[7]=='NASDAQ' for r in records if r[0]==108054),'新增身份')
    check(venue(new[193197],b[193197],'2026-11-16')=='NYSE' and venue(new[193197],b[193197],'2026-11-17')=='NASDAQ','交易所生效边界')
    OUT.mkdir(parents=True,exist_ok=True)
    doc=dict(program=sha(SCRIPT),manual=VERSION,rule=RULE,plan=sha(PLAN),snapshot=V,policy=POLICY,source=refs,
        master_columns=['ticker','venue','start','end','category','ordinal'],inputs=info,filings=filings,exchange=rows,
        changed_chains=sorted(delta),stats=dict(stats),affected=dict(deltas),indices=[list(r) for r in impact],
        columns=['id','model','observation','decision','previous_state','reason','venue_old','venue_new','review'],observations=records,
        hold=dict(GM='旧模型误入。转场后资料不得回填当时可用时间。整期隔离旧资格，横截面全部需重验，禁止直接剔除后计为通过。',
            IMRSQ='同公司2015申报列NASDAQ及IMRS，旧主档IMRS是其他发行人。另查历史交易终点及证券类别，禁止仅同码补入。',
            other='首日变化、遗漏和旧主档缺失均待核，不改变旧样本。'),eligible=False,applied=0)
    print(REPORT,save_new(REPORT,doc),stats,len(ids),deltas,impact)
if __name__=='__main__':
    with external_output_lock(M/'金融中心研究范围.lock'):run()
