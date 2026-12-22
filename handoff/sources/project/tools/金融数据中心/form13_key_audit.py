"""Rebuild the full identifier comparison from SEC XML, one manager at a time."""
import csv,hashlib,io,re,sys,tempfile,zipfile
from collections import Counter,defaultdict
from itertools import groupby
from operator import itemgetter
from pathlib import Path
from xml.etree import ElementTree as ET
from center import M,V,read,sha,guard,check,external_output_lock
from governance import RULE,PLAN,WORK,SNAP
from normalize import connect
from evidence import acquisition,save_new
from quote_check import checked_manifest
from form13_direct import DAY,raw_path,OUT as EARLY
from form13_increment import OUT as LATE
from form13_version_check import rewind
from form13_pair_replay import classify
from form13_key_gaps import OUT as GAP,REVIEW,COMMON,RAW,QUARTER,HISTORY,binding,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'季度类别原件重放'/sha(SCRIPT)[:16]/GAP.parent.name
FILE=GAP/'全部未配/缺口.json'
KEYS=FILE.parent/'逐键.parquet'
POLICY=dict(BASE,目标='从原始申报和原始证券主档独立复算所有候选、无对应及差异。覆盖整季并保存可定位的核验列。',
 判断规则='按管理人完整季度读取原件。先按主档唯一编号匹配，再对剩余逐项按证券类别和期权关系核对。不读上一次的金额或标签选候选。',
 输入='主档原 ZIP、D010 逐键分区和全部 HR、HR/A 附件及原始清单行。按整份哈希验证后解析。',
 输出='按管理人排序的核验分片。只存键、证据位置、风险与差额。按同一版本关联原值，不复制原始全表。')
FAMILY={'PUT':'PUT','CLL':'CALL','DBT':'PRN','FND':'SH','PRF':'SH','WNT':'SH','SHR':'SH','UND':'UNCLASSIFIED'}
HEAD='investorid ticker securitytype method accession_number cusip numeric_test cash_delta unit_delta n_lines n_shared classes'.split()
def reference():
    info=acquisition()['tables']
    master=read(SNAP)['tickers']
    check(sha(Path(master['path']))==info['tickers']['sha256'],'D002 raw')
    seen=defaultdict(set);common=set();ids={}
    with zipfile.ZipFile(master['path']) as z,z.open('tickers.csv') as data:
        reader=csv.DictReader(io.TextIOWrapper(data,encoding='utf-8-sig',newline=''),strict=True)
        check(reader.fieldnames==master['fields'],'D002 header')
        for r in reader:
            t=r['ticker'];p=r['permaticker']
            if r['table']=='holdings_investor':
                check(t not in ids,'duplicate manager')
                ids[t]=r['secfilings'][-10:]
                continue
            if r['table']=='stocks' and 'Common Stock' in r['category']:common.add((t,p))
            for code in r['cusips'].split():seen[code].add((t,p))
    def valid(c):
        if not re.fullmatch(r'[A-Z0-9]{8}\d',c):return False
        total=sum(int(x) for i,ch in enumerate(c) for x in str(int(ch,36)*(1+i%2)))
        return total%10==0
    exact={k:next(iter(v)) for k,v in seen.items() if len(v)==1 and valid(k)}
    catalogue=(RAW/(QUARTER+'.txt')).read_text(encoding='ascii').splitlines()
    counts=Counter(line[:9] for line in catalogue)
    opt={};shr={}
    for i,line in enumerate(catalogue):
        code=line[:9]
        if line[67:70]=='*D*':continue
        if counts[code]==1 and exact.get(code) in common and line[40:67].strip() in COMMON:
            shr[code]=exact[code][0]
        if line[9]!='*' or code not in exact or counts[code]!=1:continue
        for side,e in zip(('CALL','PUT'),catalogue[i+1:i+3],strict=True):
            check(e[10:40]==line[10:40] and e[40:67].strip()==side and e[67:70]==line[67:70],'option parent')
            if counts[e[:9]]==1 and e[:9] not in seen:
                opt[(e[:9],side)]=(exact[code][0],code)
    check('037833100' in exact and not valid('037833101') and not any(counts[c]!=1 for c,_ in opt),'identifiers')
    return ids,exact,{t for t,p in exact.values()},opt,shr
def parse(doc,newer):
    a=doc['id'];c=doc['cik']
    path=raw_path(dict(cik=c,accession=a))
    rec=(LATE if a in newer else EARLY)/'逐件'/(c+'-'+a+'.json')
    check(sha(rec)==doc['source'],'raw receipt '+a)
    raw=path.read_bytes()
    res=read(rec)['result']
    check(hashlib.sha256(raw).hexdigest()==res['raw'] and sha(path.with_suffix('.txt.json'))==res['metadata'],'原件 '+a)
    xml=raw.split(b'<XML>')[2].split(b'</XML>')[0].strip()
    check(hashlib.sha256(xml).hexdigest()==doc['attachment'] and b'<!ENTITY' not in xml and b'<!DOCTYPE' not in xml,'attachment')
    groups={};count=value=units=0
    for item in ET.fromstring(xml):
        fields={n.tag.rsplit('}',1)[-1]:(n.text or '').strip() for n in item.iter() if not len(n)}
        cusip=fields['cusip']
        qty=int(fields['sshPrnamt'])
        amount=int(fields['value'])
        kind={('','SH'):'SH',('','PRN'):'PRN',('Put','SH'):'PUT',('Call','SH'):'CALL'}.get(
          (fields.get('putCall',''),fields['sshPrnamtType']),'REVIEW')
        z=groups.setdefault((a,cusip,kind),[0,0,0,0,set()])
        z[0]+=amount;z[1]+=qty;z[2]+=1;z[3]+=int(bool(fields.get('otherManager')))
        z[4].add(fields.get('titleOfClass',''))
        count+=1;value+=amount;units+=qty
    check((count,value,units)==(doc['count'],doc['value'],res['facts']['actual_qty']),'附件单位数量')
    return groups
def replay(manager,rows,refs,docs,newer,timed,versions,unmatched):
    ids,exact,known,options,shares=refs
    cik=ids[manager];items=docs[cik]
    flags,hist=rewind(items)
    active=set() if cik in timed else set(hist[-1]['candidate'])
    chain=versions[cik]
    check(active==set(chain['candidate']) and flags==chain['issues'] and chain['vendor']==dict(id=manager,count=len(rows)),'管理人')
    allkeys=defaultdict(list);current=defaultdict(list);opt=defaultdict(list);shr=defaultdict(list)
    groups={}
    for doc in items:
        groups.update(parse(doc,newer))
    for link in groups:
        a,code,f=link
        if code in exact:
            t=exact[code][0]
            allkeys[t,f].append(link)
            if a in active:current[t,f].append(link)
        if a in active:
            if (code,f) in options:opt[options[code,f][0],f].append(link)
            if code in shares and f=='SH':shr[shares[code],f].append(link)
    has_map={t for t,f in current}
    count=Counter((t,FAMILY[s]) for i,t,s,v,u in rows)
    result=[]
    for i,t,s,v,u in rows:
        k=(t,FAMILY[s]);link=None;method='DIRECT';cause=None
        if active and count[k]==1 and len(current.get(k,[]))==1:
            link=current[k][0]
        else:
            if not active:cause='VERSION_OR_TIME'
            elif count[k]==1 and len(allkeys.get(k,[]))==1 and not current.get(k):cause='SUPERSEDED'
            elif s=='UND':cause='NO_TYPE'
            elif count[k]>1:cause='MULTIPLE_TYPES'
            elif len(current.get(k,[]))>1:cause='MULTIPLE_SOURCES'
            elif t not in known:cause='NO_IDENTIFIER'
            elif t in has_map:cause='OTHER_FAMILY'
            else:cause='NO_SAME_TICKER'
            method=None
            if active and cause!='SUPERSEDED':
                if s in ('CLL','PUT') and not current.get(k) and count[k]==1 and len(opt.get(k,[]))==1:
                    link=opt[k][0];method='OPTION_ID'
                if s=='SHR' and count[k]>1 and len(current.get(k,[]))==1 and len(shr.get(k,[]))==1:
                    link=shr[k][0];method='SHARE_TYPE'
                if link and len(groups[link][4])!=1:link=None;method=None
        a=code=dv=du=lines=shared=classes=amount=qty=None;status='NO_LINK'
        if link:
            a,code,f=link
            amount,qty,lines,shared,labels=groups[link]
            classes=len(labels)
            dv=amount-v;du=qty-u
            status=classify(dv,du)
        if cause:
            truth=unmatched.pop((i,t,s),None)
            check(truth==(cik,cause,method,a,code,amount,qty,lines,shared,status,v,u),'缺口分歧 '+str((i,t,s,cause,truth)))
        else:check((i,t,s) not in unmatched,'原始匹配冲突')
        result.append((i,t,s,method or 'UNPAIRED',a,code,status,dv,du,lines,shared,classes))
    return result
def run(trial):
    guard(OUT,6<<30)
    proof=binding()
    check(sha(FILE)=='d3491278a7b6d620419db6d41ac8670ba892e5d665d0ecd5d5f1a65732977d64' and
        sha(KEYS)==read(FILE)['file'] and sha(GAP/'依据.json')==read(FILE)['binding'] and proof==read(GAP/'依据.json'),'input')
    check(all(sha(Path(k))==h for k,h in read(REVIEW/'完整性.json')['inputs'].items())
        and all(sha(REVIEW/n)==h for n,h in read(REVIEW/'完整性.json')['refs'].items()),'versions')
    refs=reference()
    versions=read(REVIEW/'管理人.json')
    newer=read(REVIEW/'异动申报.json')
    docs=defaultdict(list)
    everything=read(HISTORY);everything.update(newer)
    for doc in everything.values():docs[doc['cik']].append(doc)
    timed={everything[a]['cik'] for a in read(REVIEW/'完整性.json')['stats']['time_differences_seconds']}
    tables=checked_manifest('holdings',acquisition()['tables'])
    files=[k for k in tables if 'year=2026/' in k]
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=dict(plan=sha(PLAN),snapshot=V,version=RULE,program=sha(SCRIPT),source=sha(FILE),
       inputs={f:tables[f] for f in files},policy=POLICY,eligible=False)
    mark=save_new(OUT/'规则.json',cfg)
    with connect() as db:
        db.read_parquet(str(KEYS),hive_partitioning=False).create_view('g')
        db.read_parquet(files,hive_partitioning=False).create_view('v')
        q=db.execute
        unmatched={tuple(row[:3]):row[3:] for row in q("""select investorid,ticker,securitytype,cik,cause,method,
            accession_number,cusip,sec_cash,sec_units,source_lines,shared_lines,numeric_test,vendor_cash,vendor_units from g""").fetchall()}
        check(len(unmatched)==91852,'未对应')
        if trial:
            ids=sorted({i for i,t,s in unmatched if i in ('PARTN6','TEACST','SYCOMO')} |
              {v[0] for v in q("""select min(investorid) from g group by cause,method,numeric_test""").fetchall()})
            extra=' and investorid in (select unnest(?))'
        else:extra=''
        cursor=q("""select investorid,ticker,securitytype,(value::decimal(23,1)*1000000)::bigint,
               (units::decimal(23,1)*1000)::bigint from v where date=?"""+extra+' order by investorid,ticker,securitytype',
               [DAY,ids] if trial else [DAY])
        def stream():
            while chunk:=cursor.fetchmany(16384):yield from chunk
        stats=Counter();managers=0
        with tempfile.TemporaryDirectory(dir=OUT) as td:
            path=Path(td)
            with (path/'evidence.csv').open('x',encoding='utf-8',newline='') as fd:
                writer=csv.writer(fd);writer.writerow(HEAD)
                for manager,group in groupby(stream(),itemgetter(0)):
                    lines=replay(manager,list(group),refs,docs,newer,timed,versions,unmatched)
                    writer.writerows(lines);stats.update(r[3] for r in lines)
                    managers+=1
                    if managers%1000==0:
                        guard(path,2<<30)
                        print('managers',managers,'keys',sum(stats.values()),flush=True)
            print('checked',managers,dict(stats),'unmatched left',len(unmatched),flush=True)
            if trial:return
            check((managers,sum(stats.values()),stats['DIRECT'],len(unmatched))==(8908,2557930,2466078,0),'整季范围')
            schema={c:'VARCHAR' if c in HEAD[:7] else 'BIGINT' for c in HEAD}
            p=path/'核验索引.parquet'
            q("""copy (select * from read_csv(?,header=true,columns="""+str(schema)+""",delim=',',quote='"',
                escape='"',auto_detect=false,strict_mode=true)) to ? (format parquet,compression zstd)""",[str(path/'evidence.csv'),str(p)])
            (path/'evidence.csv').unlink()
            db.read_parquet(str(p)).create_view('idx')
            check(q('select count(*),count(distinct (investorid,ticker,securitytype)) from idx').fetchone()==(2557930,2557930),'keys')
            tally=[list(r) for r in q('select method,numeric_test,count(*) from idx group by 1,2 order by 1,2').fetchall()]
            result=dict(binding=mark,sha256=sha(p),filings=len(everything),lines=sum(d['count'] for d in everything.values()),
                managers=managers,stats=dict(stats),checks=tally,eligible=False)
            target=OUT/'原件回放'
            if target.exists():
                existing=read(target/'覆盖.json')
                check(sha(target/p.name)==existing['sha256'] and dict(existing,sha256=result['sha256'])==result and
                  not q('select 1 from ((from idx except all from read_parquet(?)) union all (from read_parquet(?) except all from idx)) limit 1',
                   [str(target/p.name)]*2).fetchall(),'重复复核')
            else:
                save_new(path/'覆盖.json',result)
                path.rename(target)
            print(target,sha(target/'覆盖.json'),tally)
if __name__=='__main__':
    check(sys.argv[1:] in ([],['--trial']),'usage')
    with external_output_lock(M/'持仓类别回放.lock'):run(bool(sys.argv[1:]))
