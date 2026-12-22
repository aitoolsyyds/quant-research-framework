"""Q17. Exhaust the columns of every archived SEC transaction without losing repeated rows."""
from collections import Counter,defaultdict
from pathlib import Path
from operator import itemgetter
import csv,io,zipfile,sys,tempfile
from center import check,guard,read,sha,M,V,external_output_lock
from evidence import save_new
from governance import PLAN,RULE,WORK
from insider_term_dates import INDEX,LEDGER,LAYOUT,OUT as PREV,REPORT,TYPES,Z,POLICY as BASE
from insider_term_recount import CHECK
SCRIPT=Path(__file__)
OUT=WORK/'内部人原表全部列与脚注'/sha(SCRIPT)[:16]
RESULT=OUT/'原表逐键分层.json'
MORE={'NONDERIV_TRANS':'EQUITY_SWAP_INVOLVED TRANS_TIMELINESS VALU_OWND_FOLWNG_TRANS NATURE_OF_OWNERSHIP'.split()}
MORE['DERIV_TRANS']=MORE['NONDERIV_TRANS']+['TRANS_TOTAL_VALUE','UNDLYNG_SEC_VALUE']
POLICY=dict(BASE,目标='量化全列相同的交易及脚注指向，保留原表每个主键和次数。',
    范围='83 季衍生和非衍生交易。逐列对照含申报号和所有脚注引用，不含技术行号。持仓表另验。',
    判断规则='不转换数字、空值、符号、日期或大小写。按同季度、同表、同申报号和原始列逐字比较。脚注按同申报号精确匹配，非唯一或空正文不通过。',
    输出='全列仍相同和因补列分开的逐行清单，脚注缺口及原始行号。按行和组分别统计，出现次数独立保留。',
    独立验收='SQL 从 ZIP 重读全部列，另按旧索引加扩展列重建，对比行键、次数及链接异常，核对供应商影响。',
    完成条件='每季各表均与原计数和旧组数对账，每个未区分行均可由原行号恢复。依然不得据此去重、匹配供应商或授予资格。')
def csvrows(stream):
    return csv.reader(io.TextIOWrapper(stream,encoding='utf-8-sig',newline=''),delimiter='\t',strict=True)
def notes(z):
    name,=[n for n in z.namelist() if Path(n).name.upper()=='FOOTNOTES.TSV']
    result={};stats=Counter()
    with z.open(name) as f:
        it=csvrows(f)
        check(next(it)==['ACCESSION_NUMBER','FOOTNOTE_ID','FOOTNOTE_TXT'],'脚注表头')
        for row in it:
            if not row:continue
            acc,fid,body=row;stats['rows']+=1
            k=(acc,fid)
            if k in result:result[k]='NONUNIQUE'
            elif not acc or not fid or not body.strip():result[k]='EMPTY'
            else:result[k]='OK'
    stats.update(result.values())
    return result,dict(stats)
def table(z,q,t,meta,prior,lookup):
    key=LAYOUT[t].split()[0];more=MORE[t];base=['ACCESSION_NUMBER',*LAYOUT[t].split()[1:],*prior['fields']]
    with z.open(meta['member']) as f:
        reader=csvrows(f);header=next(reader)
        check(len(header)==len(set(header)) and set(header)==set([key,*more,*base]),'未知列 '+q+t)
        sk=header.index(key);pick=itemgetter(*(header.index(n) for n in base));extra=itemgetter(*(header.index(n) for n in more))
        fn=[i for i,n in enumerate(header) if n.endswith('_FN')]
        groups={};issues=[];c=Counter();count=0
        for row in reader:
            if not row:continue
            if len(row)!=len(header):raise ValueError('列数 '+q+t+str(reader.line_num))
            count+=1;common=pick(row);acc=common[0];line=row[sk];entry=(line,extra(row))
            current=groups.get(common)
            if current is None:groups[common]=entry
            elif isinstance(current,list):current.append(entry)
            else:groups[common]=[current,entry]
            refs=0;bad=False
            for j in fn:
                if not row[j]:continue
                for tag in row[j].split(','):
                    code=tag.strip()
                    st=lookup.get((acc,code),'ABSENT') if code else 'INVALID'
                    c['ref_'+st]+=1;refs+=1
                    if st!='OK':
                        issues.append([acc,line,header[j],code,st]);bad=True
            if refs:c['with_note']+=1
            if bad:c['bad_note_rows']+=1
        check(count==prior['rows']==meta['rows'],'行数')
    events=[];stats=Counter();diffs=Counter();filings=set()
    for common,entries in groups.items():
        if not isinstance(entries,list):continue
        stats['original_groups']+=1;stats['original_rows']+=len(entries)
        part=defaultdict(list)
        for line,fields in entries:part[fields].append(line)
        changes=[n for i,n in enumerate(more) if len({s[i] for s in part})>1]
        diffs.update(changes)
        if len(part)>1:stats['split_groups']+=1
        first=min(line for line,_ in entries)
        for lines in part.values():
            if len(lines)>1:
                stats['identical_groups']+=1;stats['identical_rows']+=len(lines);filings.add(common[0])
            else:stats['separated_rows']+=1
            events.extend([common[0],line,first,len(entries),min(lines),len(lines),','.join(changes)] for line in lines)
    stats['affected_filings']=len(filings)
    check([stats['original_groups'],stats['original_rows']]==prior['ambiguity']['footnotes'] and
          stats['identical_rows']+stats['separated_rows']==stats['original_rows']==len(events),'分母')
    return dict(rows=count,columns=header,member=meta['member'],stats=dict(stats),notes=dict(c),changes=dict(diffs),events=sorted(events),issues=sorted(issues))
def prepare():
    guard(OUT,4<<30)
    check(sha(CHECK)=='895a9a15b7aacc54fbacc084d1a7d188d4acf672b4a0a614c76997ece92ba55d' and
          read(CHECK)['source']==sha(REPORT) and sha(LEDGER)=='818a8e3300a8b525cb7293e337cb35045f4342a54e465f169840784b6d371a27','原索引')
    old=read(REPORT);idx=read(LEDGER)
    check(old['plan']==sha(PLAN) and old['snapshot']==V and old['version']==RULE and len(idx['quarters'])==83,'版本')
    return old,idx
def run():
    csv.field_size_limit(4<<20)
    old,idx=prepare();OUT.mkdir(exist_ok=True,parents=True)
    bind=save_new(OUT/'规则与范围.json',dict(plan=sha(PLAN),version=RULE,snapshot=V,script=sha(SCRIPT),policy=POLICY,
        ledger=sha(LEDGER),source=sha(REPORT),recount=sha(CHECK),extra=MORE,eligible=False))
    details={};totals=Counter();rows=Counter();notes_total=Counter();changes=Counter();note_table=Counter()
    for q,expected in sorted(idx['quarters'].items()):
        guard(OUT,4<<30);src=Z/(q+'.zip');manifest=INDEX/q/'manifest.json';p=OUT/(q+'.json')
        check(sha(src)==old['archives'][q] and sha(manifest)==expected,'源 '+q)
        a=read(manifest);refs={}
        for t in TYPES:
            prev=PREV/q/t/'核对.json'
            check(sha(prev)==old['files'][q+'/'+t],'来源 '+q+t);refs[t]=read(prev)
        if not p.exists():
            with zipfile.ZipFile(src) as z:
                data,coverage=notes(z)
                results={t:table(z,q,t,a['tables'][t],refs[t],data) for t in TYPES}
            save_new(p,dict(binding=bind,q=q,archive=sha(src),note_table=coverage,results=results,eligible=False))
        r=read(p);check(r['binding']==bind and r['archive']==old['archives'][q] and r['q']==q and not r['eligible'],'重读')
        note_table.update(r['note_table'])
        for t in TYPES:
            x=r['results'][t];rows[t]+=x['rows'];totals.update(x['stats']);notes_total.update(x['notes']);changes.update(x['changes'])
        details[q]=sha(p)
        if len(details)%10==0:print(q,len(details),sum(rows.values()),totals['identical_rows'],flush=True)
    check(dict(rows)==old['counts'] and totals['original_rows']==64150 and totals['original_groups']==26340,'全期对账')
    out=dict(plan=sha(PLAN),version=RULE,snapshot=V,binding=bind,source=sha(REPORT),partitions=details,rows=dict(rows),
        counts=dict(totals),notes=dict(notes_total),note_table=dict(note_table),changes=dict(changes),eligible=False,applied=0)
    print(save_new(RESULT,out),out['counts'],out['changes'],out['notes'],out['note_table'],flush=True)
if __name__=='__main__':
    with external_output_lock(M/'内部人交易时点复核.lock'):run()
