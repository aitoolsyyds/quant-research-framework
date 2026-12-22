"""Check SEC directory, report period and both representations, without treating them as independent authorities."""
from calendar import monthrange
from collections import Counter,defaultdict
from datetime import date
from pathlib import Path
import argparse,re,subprocess,shutil
from center import M,guard,read,sha,check,V,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from form13_security_list import RAW,OUT as ORIGINAL,RIGHTS,HOST,receipt,get,links,INDEX
from holding_identity import valid
from form13_rollaudit import POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'申报清单双格式核对'/sha(SCRIPT)[:16]
EXTRA='2025q1.pdf'
ARCHIVE=HOST+'/files/investment/13flist2025q1.pdf'
POLICY=dict(BASE,目标='逐季核对公开证券清单本身的报告期、状态和选项关系，妥善标记链接错误。',
 范围='D010 自 2013 年二季度至 2026 年三季度，采用 SEC 季度目录。另核实错误链接涉及的同站第一季度原件。',
 输入='SEC 目录、逐件回执、定宽 TXT 和 PDF。原文、页眉、正文、发行人及状态分别校验。',
 输出='季度范围、报告期歧义、重复哈希、逐行比较及选项重复编码数。文件仅在原始路径保存。',
 判断规则='2026 年逐行含期权。较早 TXT 仅比对 PDF 的非期权部分。页眉年度季度和说明页报告期均须一致。同源双格式一致仅证明读法。',
 业务边界=RIGHTS,核验依据='按官方定宽表 1–9、10、11–40、41–67、68–70 分列。保留第 80 位。期权编号重复不推断标的。',
 容差='比较仅去空白并统一新增和删除标志。不能忽略行序或重复次数。',
 异常分类='链接重复、未知期间、不同期间相同文件、不同版本、版式漂移和缺件待核。',
 修复方法='按官网原始文件回查不一致行，单独验证目标季度及所有来源，保留异议。',
 修复边界='不更改 SEC 文件。没有独立标识不拼接。同一编号对应多个标的时不得选择。',
 关联影响='Q03、Q14、Q16、Q19 和 Q22。清单不证明持仓已披露、可交易或已达到许可标准。',
 独立验收='按 PDF 页眉及逐行序号对 TXT 原文，后续独立回放申报行和证券代码。保留删除及歧义反例。',
 失败恢复='原始文件按内容校验。校验值变化另立版本，不覆盖。可按单季度校验。',
 完成条件='逐季分别报告可读、可比、冲突和待核。清单未核对的历史仍不放行。',
 持续维护='季度目录、版本或版式变化时冻结新范围。')
def parse_text(path):
    result=[]
    for i,line in enumerate(path.read_bytes().decode('ascii').splitlines(),1):
        check(len(line)==80 and re.fullmatch('[A-Z0-9]{8}[0-9][ *]',line[:10]) and
              line[67:70] in ('   ','*A*','*D*') and not line[70:79].strip(),'定宽或标志变化')
        result.append((i,line[:9],line[9]=='*',line[10:40].strip(),line[40:67].strip(),line[67:70].strip(),line[-1]))
    return result
def clean(s):
    return re.sub(r'\s+','',s)
def pdf_rows(path,exe):
    data=subprocess.run([str(exe),'-layout','-enc','UTF-8',str(path),'-'],capture_output=True,cwd=RAW,check=True)
    raw=data.stdout.decode()
    head=raw[:6000]
    dates=sorted(set(re.findall(r'quarter\s+ending\s+([A-Za-z]+\s+\d{1,2},\s+\d{4})',head,re.I)))
    tags=Counter(re.findall(r'Year:\s*(\d{4})\s+Qtr:\s*([1-4])',raw))
    pageids=list(map(int,re.findall(r'List of Section 13F Securities\s*\*+\s*Page\s+(\d+)',raw,re.I)))
    meta=dict(quarter=dates,tags={yr+'q'+qt:n for (yr,qt),n in tags.items()},warnings=len(data.stderr),
        pages=len(pageids),sequential=bool(pageids) and pageids==list(range(1,len(pageids)+1)))
    summary=[int(n.replace(',','')) for n in re.findall(r'(?mi)^\s*Total Count:\s*([\d,]+)\s*$',raw)]
    meta['total']=summary
    lines=[];unknown=0;body=False;pending=[]
    for line in raw.splitlines():
        if 'CUSIP NO' in line and 'ISSUER' in line:body=True;continue
        if re.fullmatch(r'\s*Total Count:\s*[\d,]+\s*',line,re.I):continue
        if not body or not line.strip() or line.strip().startswith(('Run Date:','Run Time:')):continue
        m=re.fullmatch(r'\s*([A-Z0-9]{6})\s+([A-Z0-9]{2})\s+(\d)\s+(.+)',line)
        if not m:unknown+=1;continue
        rest=m[4].strip()
        side=''
        if pending:
            side=pending.pop(0)
            if not re.search(r'\s'+side+r'(?:\s+(?:ADDED|DELETED))?$',rest):unknown+=1
        if rest.startswith('* '):pending=['CALL','PUT']
        lines.append((m[1]+m[2]+m[3],clean(rest),side))
    if pending:unknown+=len(pending)
    meta['unread']=unknown
    return lines,meta
def check_quarter(k,jobs,exe,duplicates):
    year=int(k[:4]);month=int(k[-1])*3
    end=date(year,month,monthrange(year,month)[1])
    expected=end.strftime('%B %d, %Y')
    refs={}
    for kind in ('pdf','txt'):
        key=k+'.'+kind
        if key in jobs and (RAW/key).is_file():
            refs[key]=receipt(RAW/key,jobs[key])['sha256']
    flags=[]
    data=dict(quarter=k,period=end.isoformat(),files=refs,flags=flags,eligible=False)
    if k+'.pdf' not in refs:flags.append('PDF_UNAVAILABLE')
    if k+'.txt' not in refs and year>=2020:flags.append('TEXT_UNAVAILABLE')
    if any(h in duplicates for h in refs.values()):flags.append('DUPLICATE_BYTES_ACROSS_PERIODS')
    if k+'.pdf' in refs:
        rows,meta=pdf_rows(RAW/(k+'.pdf'),exe)
        data.update(pdf=meta,rows=len(rows),options=sum(bool(a[2]) for a in rows))
        if set(meta['tags'])!={k}:flags.append('PDF_PERIOD')
        if meta['total']!=[len(rows)]:flags.append('PDF_COUNT')
        if not meta['sequential'] or meta['pages']!=sum(meta['tags'].values()) or meta['unread']:flags.append('PDF_LAYOUT')
        if {clean(d).lower() for d in meta['quarter']}!={clean(expected).lower()}:flags.append('COVER_PERIOD')
        if not rows:flags.append('NO_ROWS')
    if k+'.txt' in refs:
        txt=parse_text(RAW/(k+'.txt'))
        data.update(text_rows=len(txt),number_collisions=sum(n>1 for n in Counter(r[1] for r in txt).values()),
                  deleted=sum(t[5]=='*D*' for t in txt),option_rows=sum(t[4] in ('CALL','PUT') for t in txt))
        if k+'.pdf' in refs:
            view=[row[:2] for row in rows if year>=2026 or not row[2]]
            exp=[(code,clean(('*' if star else '')+name+label+{'':'','*A*':'ADDED','*D*':'DELETED'}[flag]))
                 for _,code,star,name,label,flag,_ in txt]
            data.update(comparable=len(view),only_pdf=sum((Counter(view)-Counter(exp)).values()),
                     only_text=sum((Counter(exp)-Counter(view)).values()))
            if view!=exp:flags.append('PDF_TEXT_DISAGREE')
    return data
def run(selected,fetch):
    guard(OUT,3<<30)
    original=ORIGINAL/'清单.json'
    cfg=read(original)
    check(cfg['directory']==receipt(RAW/'目录.html',INDEX)['sha256'] and cfg['all_links']==links()
         and cfg['plan']==sha(PLAN) and cfg['version']==RULE and cfg['missing']==[EXTRA],'目录')
    if fetch:
        with external_output_lock(M/'机构持仓取证.lock'):
            get(EXTRA,ARCHIVE,True)
    jobs=dict(cfg['urls']);jobs[EXTRA]=ARCHIVE
    exe=Path(shutil.which('pdftotext')).resolve()
    OUT.mkdir(parents=True,exist_ok=True)
    marker=save_new(OUT/'依据.json',dict(script=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,
            directory=sha(original),parser=sha(exe),supplement=ARCHIVE,eligible=False))
    hashes=defaultdict(list)
    for name,url in jobs.items():
        if (RAW/name).exists():hashes[receipt(RAW/name,url)['sha256']].append(name)
    dup={h:sorted(files) for h,files in hashes.items() if len(files)>1}
    periods=sorted({k[:6] for k in jobs})
    check(len(periods)==54 and all(p in periods for p in selected),'54 个季度')
    batch={}
    for quarter in selected or periods:
        report=check_quarter(quarter,jobs,exe,dup)
        batch[quarter]=report
        print(quarter,report.get('rows'),report.get('only_text'),report.get('only_pdf'),report['flags'],flush=True)
    if not selected:
        check(len(hashes)+sum(len(x)-1 for x in dup.values())==len(jobs),'依赖下载未完成')
        f=OUT/'逐季检查.json'
        print(f,save_new(f,dict(binding=marker,duplicates=dup,periods=batch,eligible=False)))
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('period',nargs='*')
    parser.add_argument('--supplement',action='store_true')
    args=parser.parse_args()
    with external_output_lock(M/'季度目录复核.lock'):run(args.period,args.supplement)
