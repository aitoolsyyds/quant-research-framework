"""On-demand integrity report. No downloads, writes, scheduling or new permissions."""
from issuer_v1.integrity import *
from issuer_v1.counter_anomaly import assign_events,RECEIVED
from health02 import OPTIONS
from zoneinfo import ZoneInfo
import sys
TRIALS={'isolated-checks.json':'55ddb3fab3318875b3d4e96e7d92ba4471088a7b2ea17bfc6af99bfa14df9b61',
        'branch-checks.json':'714b83d9a5cd0a6c87a0d9aff11f61b4959cde194d63e99abec6480de09acfa3'}
def testing(agent):
    for doc,h in TRIALS.items():
        result=agent.load(BASE/doc,h)
        agent.dependencies(result['inputs'])
        if doc=='isolated-checks.json':
            require(result['manifests']==EXT and not result['real_pointers_changed'] and len(result['tests'])==59 and
                    set(result['tests'].values())=={'ok'},'test coverage')
        else:
            require(result['release_hashes']==EXT and not result['release_changes'] and len(result['unavailable_groups_only'])==8 and
                    result['initial']==result['restored'] and set(result['initial'].values())=={'一致'},'dependency control')
def flag_receiver(agent):
    extended(agent,KIND)
    counter=agent.load(DATA/'readback-anomaly-01.json','f4edf597c2a7a76f48a2c2c03567e6ab2fb48084207a21536a60aa7d88b715b1')
    agent.dependencies(counter['inputs'])
    receipt=agent.load(F/'01-anomaly-receipt-0d0f400810354096.json',RECEIVED)
    root=DATA/KIND
    path=root/agent.load(root/'current.json',receipt['review']['entry'])['manifest']
    m=agent.load(path,ANOMALY)
    c=agent.load(path.with_name('checks.json'),m['files']['checks.json'])
    require(assign_events(m,c,receipt)==counter['per_owner_digest'] and not counter['signal_received'] and not counter['eligible_for_B05'],'exception receipt')
def check_one(agent,state,key,fn):
    agent.group=key
    agent.groups[key]=set()
    try:
        fn()
        state[key]='一致'
    except (ValueError,TypeError,KeyError,OSError,IndexError,AttributeError,ArithmeticError) as ex:
        state[key]='未核通过，检查缺件、撤回或版本 ('+type(ex).__name__+')'
def perform(public_only=False):
    personal_checks()
    agent=Recheck()
    print('只读本机文件，正在复核摘要。不会下载新行情或启用定时任务。',flush=True)
    with locked(MVP,False):
        if public_only:
            states={}
            check_one(agent,states,'原始申报与金额',lambda:agent.purpose('sec',SEC_SHA))
            check_one(agent,states,'公开申报和权益日期',lambda:extended(agent,PUBLIC))
            check_one(agent,states,'01 申报逐行回执',lambda:extended(agent,PUBLIC,COUNTERS[PUBLIC]))
        else:
            states=agent.run()
            states.update(independent_groups(agent))
            check_one(agent,states,'01 小数股与零量逐键回执',lambda:flag_receiver(agent))
            check_one(agent,states,'新增用途的中断恢复与缺件回执',lambda:testing(agent))
        verify_snapshot(agent,states)
    now=datetime.now(timezone.utc)
    print('本机复核时刻 UTC',now.isoformat(timespec='seconds'),' / 纽约',now.astimezone(ZoneInfo('America/New_York')).isoformat(timespec='seconds'))
    for name,value in states.items():print('  ',name,'·',value)
    if not public_only and states.get(OPTIONS['current_check'])=='一致':
        receipt=agent.current['price_receipt']
        print('最后可查的行情收件对应',receipt['last_archived_observation'],'，历史快照已过期。当前资格与新行情未核。')
    print('公开页只核对申报和公告日期。未确认股息实际到账、完整历史资格、首收时刻或未调整成交量。')
    if not public_only:
        print('个人核对仅限订阅仍有效、订阅人本人在本机使用。本次未查询订阅账户。')
    print('长短线历史和当期信号均未发行。候选数、续持和退出待核。')
    failed=[k for k,v in states.items() if v!='一致']
    if failed:
        print('受影响的项目暂停使用。其余核对结果按各自用途查看。')
        return 1
    print('已核对',len(states),'组本机文件与回执。文件一致不能证明方法有效。')
    return 0
if __name__=='__main__':
    require(sys.argv[1:] in ([],['--public']),'unexpected option')
    sys.exit(perform(bool(sys.argv[1:])))
