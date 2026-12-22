"""Check archived board data, full exports and interaction in an isolated Node DOM test."""
import subprocess,json
from show_issuer_history_v321 import *
from show_history_v321 import INDEX as BEFORE
from verify_trial_v32 import rows
from tempfile import TemporaryDirectory

def run():
    prepare()
    test=CODE.with_name('test_history_board_ui_v32.cjs')
    check(sha(test)=='5bdf4b0bb5213f1449113490fae3961522045e1c7f7a34c4d315d1c5a79dd922','test')
    check(sha(INDEX)=='9a1ba47538b0102b58c2bdf7280cba935685a1176872763ba942308ae3262f5a','fresh')
    check(sha(BEFORE)=='8c31b9dc0cd3b4b0d96b0ab6a168168fa80a6337eed59b6625ab2c2b18522220','before')
    for r in [INDEX,BEFORE]:
        for name,h in read(r)['files'].items():check(sha(r.parent/name)==h,name)
    def payload(p):
        return json.loads((p.parent/PAGE).read_text().split('application/json">')[1].split('</script>')[0])
    old,cur=map(payload,[BEFORE,INDEX])
    dates=['2019-12-16','2019-12-17']
    changed={b+d for b in ('up','down') for d in dates}
    check({k for k in old['top'] if old['top'][k]!=cur['top'][k]}==changed,'changes')
    check(old['periods']['long']==cur['periods']['long'] and
       {d for d,v in old['periods']['short'].items() if cur['periods']['short'][d]!=v}==set(dates),'calendar')
    for k in changed:
        check([x[:2]+x[3:] for x in old['top'][k]]==[x[:2]+x[3:] for x in cur['top'][k]],'members')
    seen={}
    for d,b in [(d,b) for d in dates for b in ['up','down']]+[('2019-11-29','g')]:
        p=OUT/(d+'-'+b+'.csv')
        data=rows(p)
        check(len(data)==len(set(r['永久ID'] for r in data))==(2407 if b=='g' else 2409),'coverage')
        for i,x in enumerate(cur['top'][b+d]):
            r=data[i]
            check((int(r['名次']),r['永久ID'],r['主档代码'],round(float(r['百分位']),9))==(i+1,'SHARADAR:'+x[0],x[1],x[2]),'values')
        if b=='g':check(data[10]['主档代码']=='MSON' and data[10]['报告期']=='2019-06-30','report')
        else:
            check(sum(bool(r['名次']) for r in data)==1712 and
               [r['未评分原因'] for r in data if r['主档代码']=='ONCE']==['SEC_IDENTITY_REVIEW'],'ONCE')
        seen[p.name]=sha(p)
    with TemporaryDirectory(dir=OUT) as td:
        f=Path(td)/'check.cjs'
        f.write_text(test.read_text().replace('1cc61983b74e404bdf768d3a90be21d3efc9ccf3808c0fcf86642d89a39438ed',read(INDEX)['files'][PAGE]))
        node=json.loads(subprocess.check_output(['node',str(f),str(OUT/PAGE)],text=True,timeout=90))
    check((node['checked'],node['seats'])==(6192,123436),'interaction')
    data=dict(code=sha(Path(__file__)),source=sha(INDEX),node=node,exports=seen,formal=False,returns_read=False)
    p=OUT/'页面与导出复核.json'
    if not p.exists():write(p,data)
    check(read(p)==data,'readback')
    record('05',p)
    print(p,sha(p),node)

if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run()
