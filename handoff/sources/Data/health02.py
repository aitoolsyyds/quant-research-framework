"""Local user-initiated integrity and availability report. No remote calls, no writes, no scheduler."""
from handoff import *
from archive02 import personal_checks
from leaf02 import checked
from gate02 import validate
from prepare import et
from verify_01 import EXPECTED
from joint02 import PKEY,DKEY,SEC_SHA,CURRENT
from receiver02 import HIST,ARCHIVE,RISK_V2
from windowproof02 import JOINT
from zoneinfo import ZoneInfo
import sys
PINS={'historical':EXPECTED,'sec':SEC_SHA,'diagnostics':DKEY,'personal':PKEY,'current_check':CURRENT}
OPTIONS={'historical':'历史时钟和分母','sec':'原始申报与金额','diagnostics':'逐键缺件','personal':'个人存档公式','current_check':'目录及收件元数据'}
PROOFS={'历史缺件':(ARCHIVE,'historical',HIST),
        '当期缺件':(DATA/'assessment/current-21c52614a50fa1fb3e0c','current','c97ed710c73952b8aacbd92b8bd8f4bffd985bd3dfdc76b31d0ffb8c3fbb8c6a')}
ADDITIONAL={'风险原档复算':('risk-evidence-v2.json',RISK_V2,'inputs'),
     '跨年计划日历':('session-extension.json','54cfb3630b5ed6cd22335d3780f16ce94ec6c26ae5b46c4c9c98c04e090a6790','inputs'),
     '01 风险与成交量回执':('readback-risk-v2-01.json','eebe50d39191c4b6d10ba020539e4471773633d956e2b5494af3f1ff942df3ed','source_inputs'),
     '01 同批接收与刷新':('joint-01.json',JOINT,'pins')}
def signature(p):
    t=p.stat()
    return (t.st_dev,t.st_ino,t.st_mtime_ns,t.st_ctime_ns,t.st_size)
class Recheck:
    def __init__(self):
        self.sources=Sources()
        self.refs={}
        self.groups={}
        self.current=None
    def confirm(self,p,h):
        key='project' if p.is_relative_to(PROJECT) else 'results'
        root=PROJECT if key=='project' else ROOT
        check_path(p,root)
        a=signature(p)
        self.sources.pin(p,h)
        require(self.refs.setdefault(p,a)==a==signature(p),'changed during check')
        self.groups[self.group].add(p)
        return p
    def load(self,p,h):
        d=self.confirm(p,h).read_bytes()
        require(sha(d)==h,'metadata changed')
        return json.loads(d)
    def dependencies(self,index):
        for k,h in index.items():
            prefix,s=k.split('/',1)
            require(prefix in ('project','results') and not Path(s).is_absolute() and '..' not in Path(s).parts,'input name')
            self.confirm((PROJECT if prefix=='project' else ROOT)/s,h)
    def purpose(self,role,pin):
        root=DATA if role=='historical' else DATA/role
        ptr=root/'current.json'
        view=self.load(ptr,digest(check_path(ptr,DATA)))
        require(view['status']=='diagnostic_only' and view['sha256']==pin,'撤回或换版')
        m=check_current(DATA,pin,False) if role=='historical' else checked(role,pin,False)
        path=root/view['manifest']
        require(m==self.load(path,pin) and m['batch_id']==view['batch_id'],'release identity')
        for k,h in m['files'].items():self.confirm(path.with_name(k),h)
        self.dependencies(m['sources'])
        if role=='current_check':self.current=m['summary']
    def proof(self,base,mode,h):
        m=self.load(base/'manifest.json',h)
        require(m['status']=='not_issued' and m['scope']==mode and not any(m['permission'].values()),'invalid negative evidence')
        for k,pin in m['files'].items():
            require(Path(k).name==k,'name')
            self.confirm(base/k,pin)
        self.dependencies(m['inputs'])
        for lane in ('long','short'):
            raw=(base/(lane+'.json')).read_bytes()
            require(sha(raw)==m['files'][lane+'.json'],'decision drift')
            validate(mode,lane,raw)
    def supplemental(self,file,h,field):
        row=self.load(DATA/file,h)
        self.dependencies(row[field])
        if file=='joint-01.json':
            other=self.load(MVP/'Framework/joint-02-f84e9eb2e09c4172.json','01461b7c5b3747b15d11069c917a7de38e1361021a1ed65ed7c27e10dc205f14')
            require(other['counter']==h and set(other['uses'])==set(PINS),'receiver scope')
            for k,pin in PINS.items():
                item=(row['prior']|row['receipts'])[k]
                check=other['uses'][k]
                require((item['sha256'],item['task'],item['batch_id'],len(item['events']))==
                         (pin,check['task'],check['batch'],check['events']) and check['manifest']==pin,'handoff')
                for t,ident in item['events'].items():
                    ev=self.load(MVP/'Framework/events'/(ident+'.json'),ident)
                    require(ev['status']=='verified' and ev['checked']==t and ev['task']==item['task'],'receipt')
    def run(self):
        jobs={**{OPTIONS[r]:(self.purpose,(r,pin)) for r,pin in PINS.items()},
              **{n:(self.proof,x) for n,x in PROOFS.items()},**{n:(self.supplemental,x) for n,x in ADDITIONAL.items()}}
        states={}
        for group,(method,args) in jobs.items():
            self.group=group
            self.groups[group]=set()
            try:
                method(*args)
                states[group]='一致'
            except (ValueError,KeyError,TypeError,IndexError,AttributeError,OSError,ArithmeticError) as exc:
                states[group]='未核通过，核对原件、撤回或版本 ('+type(exc).__name__+')'
        for group,paths in self.groups.items():
            try:
                if any(signature(p)!=self.refs[p] or p.resolve()!=p for p in paths):states[group]='核对期间发生变更，停止使用'
            except OSError:states[group]='核对期间失去访问，停止使用'
        return states
def main():
    personal_checks()
    print('本机资料复核中。仅验证现有文件和回执，无联网、无行情下载、无定时任务。',flush=True)
    audit=Recheck()
    with locked(MVP,False):
        checks=audit.run()
    for k,v in checks.items():print(k,'·',v)
    t=datetime.now(timezone.utc)
    print('复核时刻',t.isoformat(timespec='seconds'),' / 纽约',t.astimezone(ZoneInfo('America/New_York')).isoformat(timespec='seconds'))
    if checks[OPTIONS['current_check']]=='一致':
        c=audit.current
        if t>=et(c['captured']):
            print('目录收件',c['captured'],'/ 最近可查行情回执',c['price_receipt']['last_archived_observation'],'/ 已过期')
        else:
            checks[OPTIONS['current_check']]='本机时钟早于目录收件'
            print(checks[OPTIONS['current_check']])
    print('历史和当期均未发行长短线信号。候选数未知，续持和退出待核。')
    print('一致只指可回查当次文件。个人资料只限订阅仍有效时本人在本机核对。')
    if any(status!='一致' for status in checks.values()):
        print('有未核项目。停止使用受影响资料，恢复原件或核准另版后重试。')
        return 1
    print('全部本地证据一致。未修改发布或当前状态。')
    return 0
if __name__=='__main__':sys.exit(main())
