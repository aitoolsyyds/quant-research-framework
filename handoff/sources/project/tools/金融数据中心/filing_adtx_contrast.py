"""Check sign direction against original and next-year comparative disclosures before any promotion."""
from filing_adtx import (PROPOSAL, SEC, CIK, TAGS, V, WORK, RULE, PLAN, read, sha, guard, M, check, external_output_lock,
    ET, Path, save_new, connect, re, extract, sources, compare, ROWS, REPORT)
from filing_adtx_verify import PROOF, REF, ZIP, POLICY as BASE, vendor
from filing_shift_sources import locate,accepted,path
from symbol_documents import parse
SCRIPT=Path(__file__)
OUT=WORK/'财报成本反例'/sha(SCRIPT)[:16]
RESULT=OUT/'ADTX.json'
POLICY=dict(BASE,目标='防止重述版覆盖正确原报。对照同公司相邻年度第一季的相反差异。',
 范围='2024 第一季原申报、次年第一季比较列、两版 ZIP 以及历史实际引用。2025 第一季隔离试算另行绑定。',
 判断规则='同申报内联主表和附件报表按主体、季度、美元、精度及合并口径一致。另取次年比较列核同五项金额。与供应商两个版本分别对照。',
 独立验收='从原始压缩包及月度清单重新识别原有引用，确认未误改。两次申报同源，不计两家独立数据商。')
ACC='0001213900-24-045191'
def locate_old():
    rows,missing=locate([dict(cik=CIK,possible_id=ACC)])
    r=rows[ACC];f=path(r)
    check(r['reportDate']=='2024-03-31' and r['filingDate']=='2024-05-20' and r['form']=='10-Q' and r['cik']==CIK,'期间')
    return r,f,f.with_name(r['primaryDocument']),f.with_name(ACC+'-index.htm')
def values(root,inline=False):
    c,=[e.get('id') for e in root.findall('.//{*}context') if e.findtext('{*}entity/{*}identifier')==CIK and
       e.findtext('{*}period/{*}startDate')=='2024-01-01' and e.findtext('{*}period/{*}endDate')=='2024-03-31'
       and not e.findall('.//{*}segment') and not e.findall('.//{*}scenario')]
    usd=[e.get('id') for e in root.findall('.//{*}unit') if len(e)==1 and e.findtext('{*}measure')=='iso4217:USD']
    amt={}
    for k,tag in TAGS.items():
        candidates=[e for e in root.findall('.//{*}nonFraction') if e.get('name')=='us-gaap:'+tag] if inline else [
            e for e in root if '/us-gaap/' in e.tag and e.tag.endswith('}'+tag)]
        v,=[e for e in candidates if e.get('contextRef')==c]
        check(v.get('unitRef') in usd and v.get('decimals')=='0','金额')
        if inline:check(v.get('scale')=='0' and v.get('sign') in (None,'-') and v.get('format')=='ixt:num-dot-decimal','标记')
        amt[k]=int((v.get('sign') or '')+v.text.replace(',',''))
    return c,amt
def run():
    guard(OUT,4<<30)
    check(sha(PROOF)=='3e882bbe517bd3b58dbdcd3f4ef5c679f4f1afd37e46d533a0e402194319684e' and read(PROOF)['proposal']==sha(PROPOSAL),'对照')
    r,f,main,idx=locate_old()
    h,_=parse(r,accepted(r))
    d=compare(ACC,idx,h)
    check(d['header_agrees'] and d['json_clock_agrees'] and not d['issues'] and not d['unmatched_inputs']
      and not d['missing_renders'] and (d['declared'],d['container'])==(70,69) and h['issuers']==[CIK],'附件')
    check(sha(main)==read(main.with_suffix('.htm.json'))['sha256']=='e776471c6460d7b52323aeb31836872a6b5434126924ad1c66d54f6e5084326e','正文')
    primary=f.read_bytes().split(b'<DOCUMENT>')[1].partition(b'<XBRL>')[2].partition(b'</XBRL>')[0].strip()
    body,n=re.subn(rb'<script\b[^>]*></script>',b'',main.read_bytes(),flags=re.I)
    check(n==1 and body.strip()==primary and b'<!ENTITY' not in primary and b'<!DOCTYPE' not in primary,'原件')
    other,_,_,head,_=sources()
    a,v=values(ET.fromstring(primary),True)
    b,w=values(ET.fromstring(extract(f.read_bytes(),h)[1]))
    c,z=values(ET.fromstring(extract(other.read_bytes(),head)[1]))
    check(v==w==z==dict(revenue=79680,cor=65799,gp=13881,opex=11549527,opinc=-11535646)
       and v['revenue']-v['cor']==v['gp']==v['opex']+v['opinc'],'原件与下一年度比较')
    archives=read(ZIP/'范围.json')['files']
    keys={}
    for name in ('base','snapshot'):
        rows=vendor(archives[name])
        keys[name]={}
        for dim in ('ARQ','MRQ'):
            (i,row),=[val for k,val in rows.items() if k[1]==dim and k[3]=='2024-03-31']
            exp=v if dim=='ARQ' else dict(v,cor=-65799,gp=145479,opinc=-11404048)
            check(all(int(row[k])==val for k,val in exp.items()),'原包')
            keys[name][dim]=[i,row['date'],exp]
    meta=read(REF)
    check(sha(ROWS)==read(REPORT)['rows'] and sha(Path(meta['fact']['path']))==meta['fact']['sha256']
        and all(sha(Path(p))==t for p,t in meta['months'].items()),'历史归档')
    with connect() as db:
        n,=[v[0] for v in db.execute("""select ordinal from read_parquet(?) where ticker='ADTX' and dimension='ARQ'
           and date='2024-05-20' and reportperiod='2024-03-31' and security_id=? and cor='65799'""",[meta['fact']['path'],SEC]).fetchall()]
        uses=[v[0] for v in db.execute("""select observation_date from read_parquet(?) where security_id=? and exact is not null
          and route='ARQ' and list_contains(quarter_ordinals,?) order by 1""",[list(meta['months']),SEC,n]).fetchall()]
        control=db.execute("""select distinct observation_date from read_parquet(?) where security_id=? and
            ordinal=? and ticker='ADTX' and dimension='ARQ' and reads_revenue_cor order by 1""",[str(ROWS),SEC,n]).fetchall()
        check(uses==[x[0] for x in control]==['2024-08-30','2024-09-30','2024-11-29','2024-12-31','2025-02-28','2025-03-31']
          and set(uses).isdisjoint(read(PROOF)['monthly_uses']),'对照月')
    rec=dict(snapshot=V,version=RULE,program=sha(SCRIPT),plan=sha(PLAN),policy=POLICY,proof=sha(PROOF),primary=str(main),
       primary_hash=sha(main),directory=d,filing=r,reference=sha(REF),archives=sha(ZIP/'范围.json'),sources=keys,amounts=v,
       contexts=[a,b,c],comparative=sha(other),ordinal=n,months=uses,rows=sha(ROWS),eligible=False,corrected=0,
       pending=['两份申报附件数待核','未证明供应商时点及 MRQ 最终来源','隔离反向差异，保留原 ARQ'])
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(RESULT,rec),uses)
    check(read(RESULT)==rec,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
