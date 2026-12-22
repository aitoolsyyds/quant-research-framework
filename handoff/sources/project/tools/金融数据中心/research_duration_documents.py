"""Compare all SEC duration hits to rendered table headings. Isolate reversed structured columns."""
from research_notice_proof import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
 connect,VERSION,TemporaryDirectory,persist,POLICY as BASE,CF,csv,json,zipfile,Decimal,defaultdict,RAW,html,re,
 REPORT as PROOF,P,read_inputs)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'原件展示列复核'
REPORT=DEST/'累计与季度分列.json'
POLICY=dict(BASE,目标='逐件查验全部同档累计命中的表头、行、正负号与次序。识别结构化期间标签与展示相反的记录。',
 范围='仅本版候选所指的32份SEC原件。原始表按文档、SHA256、表序及对应表头锁定。其他文件不套用人工规则。',
 判断规则='回读原始JSON位置和美元值，再核对主件表头、季度列和累计列。年度按季度四列加总交叉比较。结构化列与展示冲突时隔离，不应用自动改值。',
 核验依据='公开文件原始HTML、表格与原始申报号。保留期间、原始值、对照值、先后时序与文字指引。实际币种与缩放同时要求展示值和SEC美元标签匹配。',
 输出='逐档原件检查、原始行处理建议、逐月风险、未来证据限制。只针对时间跨度，不推断可替换性。',
 业务边界='主体、前身、同期重述和交付时间仍需单独判定。金额相等只是线索。已用原始记录不修改。复验队列只作质量管理，不做交易输入。',
 独立验收='正文表头和季度合计与结构化值交叉检查。反例包括IBAL和LASE标签位置、负毛利、跨年以及不同会计主体。',
 完成条件='所有候选原行、同档配对、交叉证据、时期和触发月份全部对账。影响不得延伸到未经证明的时钟。')
HASHES={
  "0000950170-22-024488": "34c8b8c051397bd63cc7b98655f7ffba0395b62a4966b158a3af8c3fc8eb9711",
  "0000950170-24-096912": "1ab0900e415758df8680e7c8afaebad2c0a5211cdb41a2bcff1f94ec18436830",
  "0001140361-21-037751": "c0539baef47758966b8d05fe74a768217f96dc2c690c03781e405c832f55ab06",
  "0001144204-18-014946": "d34c92a94d7984a4620ef8e3d500a1a092eb9130f2c507bdf88b330b6e9f29c1",
  "0001193125-19-078332": "559ed909bbcfed3ff2e3b67cdc80fa932646f38df3371781c9e1ef56d4e11ef2",
  "0001213900-24-098435": "1ac34d3cb8182515352daa132a3ef814e268d393516b7726e412013ab40a7b88",
  "0001213900-25-043597": "5c0a378116433f804f04c086b1afaa3b2b26054bef76dd51b6d713798cbd7da5",
  "0001493152-23-029680": "977056c09cf88e928a0aa080e88f90381dadabf43fbdefbf92150c22ab0b94f9",
  "0001493152-24-032108": "8d9d8fdfa3b7acf72479be99d4881247bef8eac502781ee9a5ea72e04dff3215",
  "0001558370-23-010248": "71f1e21c0d96c7f35c21ebfb2d1edc4102ffd94abbe8cb00d2383178c17c7882",
  "0001558370-23-018856": "b2c51088c0743cd56309345ea09a4d60ce7d6f4adbf15a57043444d809672c00",
  "0001607062-19-000268": "919f0386e65c2102931fe247e8f1523fb398a8547bfc748d4c4018b7fc4beb9a",
  "0001628280-19-002990": "86a2b705a4e3923bf83be92427016f79f36132e9a3d82ef80b161617cef81397",
  "0001628280-21-016228": "e5661465233a4cafea48cf06954cf8bbee1685a7e71ee7ba517e58a48ef59517",
  "0001628280-21-022219": "87cb7b69f36ced8977bf423fcd57702c94390d13cae40c670d0eb3c7a9016195",
  "0001628280-21-023285": "4d7bb6d6c316656d0d84f3a9752e709c37197b678c5c16e4833a1f2a4ba039f3",
  "0001628280-22-028974": "b9f5a28e7a8918c87921a979668d1f58b30aa74fc0ceda478ad5f0062308d6cc",
  "0001628280-22-030600": "653ab08cb78b08b31b4b38a3b6405c61716c236154a4b5a6778b6813b37a4990",
  "0001628280-23-038789": "f5964ca72cad40ee344eee5a6b652cd55d983cb3d41926d554c95cf215b8752d",
  "0001635282-19-000016": "f9b50979ba438974036c518c5676a095fee5366b118cf0a2f1c4d4edccd33289",
  "0001647088-18-000006": "d613244f62d01367e5ced473786c636c19d41da266bd79f28dc1a26cd6b745b5",
  "0001654954-21-009069": "12c5db57f933de1f9dda424b714ef767b6a0d4a4fa39c922e2dafba60b82990e",
  "0001654954-22-008386": "b272bfa530a229f27ed80c83d43ce335e9c5836132d0dd8b301b502926506c52",
  "0001654954-24-010635": "be6dbf5fd1082607df73476e8709f2154d922ed2a45450ca2c2cb5be29c09b42",
  "0001731289-21-000006": "361aee34e5862866b8b0333641dceb4e66c25f071d1f9cbad09be398dbf03526",
  "0001731289-21-000058": "4a429ca495ce5e9bdf6d5efd7c03ba5a40e5f457d5e28989679e21dbfa527593",
  "0001774155-21-000095": "d8ffa35deb80d9179a10567947a8eaceb37438b1bd7a7f18964caa4edf46739d",
  "0001785592-22-000016": "ef109ca8e5ad69fa33f80ce19afd7cff2ddb31ef33474c09eaee46ca66e9409e",
  "0001801169-21-000120": "25961faad40da332672b039d24032c62d4db5716c47352bdff018e48ee26bb91",
  "0001823144-22-000015": "ca2e543e83b9374bf60d583612b61fdeeea59c0f727156f7adf5c8c14cf3196e",
  "0001844505-24-000077": "70fd6986ad11d3c5e05d961794b5b234dfd479ca3fe51458e4040effaa117fee",
  "0001941536-23-000013": "93c44d189ef8d2744f21d667f6128b86344b9d80a1608a75fc792ebc5c6a57be"
}

def plain(raw):
    return ' '.join(html.unescape(re.sub('<[^>]*>',' ',raw)).replace('\u200b',' ').split())
def numbers(row):
    return [0 if n=='—' else int(n.replace(',','').replace('(','-').replace(')','').replace(' ','')) for n in
        re.findall(r'\(\s*[\d,]+\s*\)|\d[\d,]*|—',row)]
def verify_table(p,ticker,end,quarter,total):
    body=p.read_text(errors='replace')
    year=end[:4]
    for i,t in enumerate(re.findall(r'(?is)<table\b.*?</table>',body)):
        header=plain(t)[:290].lower()
        for j,r in enumerate(re.findall(r'(?is)<tr\b.*?</tr>',t)):
            row=plain(r)
            if not row.lower().startswith('gross') or '%' in row:continue
            n=numbers(row)
            status='OLD_EQUALS_LONG_COLUMN'
            cols=None
            if ticker=='IBAL':
                if 'three months six months 2019 2018 2019 2018' in header and n==[379523,204278,665222,773041]:
                    offset=2019-int(year);cols=(n[offset],n[offset+2])
                    status='DISPLAY_SUPPORTS_OLD_TAGS_REVERSED'
            elif ticker=='LASE':
                if 'three months ended for the six months ended for the three months ended for the six months ended' in header and '2021 june 30, 2021 june 30, 2020 june 30, 2020' in header and n==[750737,1374725,347016,468147]:
                    check((quarter,total)==(347016,750737),'异年标签')
                    return i,j,1,n[0],n[1],'DISPLAY_SUPPORTS_OLD_YEAR_MISMATCH'
            elif ticker in ('WSC','ORGO','NKLAQ','RMNI'):
                if ticker=='WSC' and 'q1 q2 q3 q4 full year' in header and n==[37938,39583,41269,46780,165570]:
                    check(sum(n[:4])==n[4],'年累计');cols=n[3],n[4]
                if ticker=='ORGO' and 'three months ended december 31, 2018' in header and n==[21008,26252,31292,46089]:
                    cols=n[3],sum(n)
                if ticker=='NKLAQ' and 'fiscal quarter ended' in header and 'december 31, 2019' in header and n[-4:]==[5,155,-11,62]:
                    cols=n[-4],sum(n[-4:])
                if ticker=='RMNI' and 'q1 q2 q3 q4' in header and '2017' in header and len(n)==8:
                    a=n[:4] if header.startswith('2017') else n[4:]
                    if a==[30714,32511,33502,33008]:cols=a[3],sum(a)
            elif ('three months' in header and ('six months' in header or 'nine months' in header)
                  and year in header and len(n)==4):
                cols=n[1],n[3]
            if cols:
                if ticker=='IBAL':
                    check(cols==(total,quarter),'原表错列');return i,j,1,*cols,status
                for scale in (1,1000):
                    if (cols[0]*scale,cols[1]*scale)==(quarter,total):
                        return i,j,scale,quarter,total,status
    raise ValueError('原件列不一致 '+ticker+' '+p.name)
def compare(db,tmp,pins):
    q=db.execute
    path=tmp/'doc.csv';seen=set()
    with path.open('w',newline='') as stream,zipfile.ZipFile(CF) as z:
        emit=csv.writer(stream).writerow
        emit('idx ticker cik reportperiod acc filed doc url old_gp quarter_tag long_tag table_no row_no multiplier display_q display_long result'.split())
        for idx,ticker,cik,end,acc,filed,doc,old,x,y,qp,lp,st,lt in q("""select c.idx,o.ticker,c.cik,c.reportperiod,c.acc,c.filed,c.doc,o.gp,
              c.quarter_gp,c.long_gp,c.qpos,c.longpos,c.q_start,c.long_start from candidate c join orig o using(idx) order by c.idx,c.acc""").fetchall():
            rel=str(int(cik))+'/'+acc.replace('-','')+'/'+doc
            p=RAW/rel;meta=p.with_suffix('.htm.json');h=read(meta)
            check(sha(p)==HASHES[acc]==h['sha256'] and h['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and h['bytes']==p.stat().st_size,'来源')
            pins[str(p)]=HASHES[acc];pins[str(meta)]=sha(meta);seen.add(acc)
            facts=json.loads(z.read('CIK'+cik+'.json'))['facts']['us-gaap']['GrossProfit']['units']['USD']
            for pos,start,val in [(qp,st,x),(lp,lt,y)]:
                a=facts[int(pos)]
                check((a['accn'],a['filed'],a['start'],a['end'],a['val'])==(acc,filed,start,end,int(val)),'期间')
            check(old==y and x!=y,'触发')
            loc=verify_table(p,ticker,end,int(x),int(y))
            emit([idx,ticker,cik,end,acc,filed,doc,h['url'],old,x,y,*loc])
    check(seen==set(HASHES),'目录')
    q("""create temp table cols as select * exclude(idx),idx::bigint idx from read_csv(?,header=true,all_varchar=true)""",[str(path)])
    path.unlink()
    check(not q('select idx from cols group by idx having count(distinct (display_q,display_long,result))<>1').fetchall(),'多档分歧')
    q("""create temp table scope as with unique_rows as (select distinct idx,ticker,display_q,display_long,old_gp,result from cols)
       select d.security_id,d.d,d.cut,d.route,d.idx,d.observed_by_cut,u.* exclude(idx),p.prior_notice,
         d.transition_risk,false eligible,false applied from details d join unique_rows u using(idx) join panel p using(security_id,d)
       where d.duration_risk""")
    check(q("""select count(*),count(distinct(security_id,d)),count(distinct idx),countif(eligible or applied)
       from scope""").fetchall()==[(159,159,29,0)],'受影响范围')
    return [list(x) for x in q("""select result,count(distinct idx),count(distinct security_id),count(*),countif(route='ARQ'),
       countif(prior_notice),countif(observed_by_cut),countif(transition_risk) from scope group by 1 order by 1""").fetchall()]
def run():
    guard(OUT,4<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=read_inputs(db)
        check(sha(PROOF)=='bf3a7f30d78754a118d47e597f5a1d6c64c35bf0f86921fff03356c50c0b079d','上游')
        pins[str(PROOF)]=sha(PROOF)
        stats=compare(db,Path(tmp),pins)
        files=persist(db,Path(tmp),[('原件定位','cols','idx,acc'),('观察影响','scope','security_id,d,idx')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,policy=POLICY,
          files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'试点原行回查.lock'):run()
