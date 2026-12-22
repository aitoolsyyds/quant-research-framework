"""Reuse the verified pair engine with the scope from a validated pair contract."""
import ast
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import stat
from subprocess import SubprocessError
import sys
import time
from types import SimpleNamespace

sys.path.insert(0,str(Path(__file__).resolve().parent))
from pair_binding import CONTRACT, HERE, MONTH, MONTHLY, PY, REAL_LOCK, checked, need, pin, read, seal
from pair_parent import drain, journal_launch, now, wait_all

CALLBACKS = ('month_preflight','final_daily_plan','await_day_prepare','joined','collect_real')


def hooks(interface, contract):
    day, month = contract['pair']
    need(month==MONTH and contract['daily']['scope']==day and contract['month']['scope']==MONTH
         and interface['original_parent_source']==contract['original_parent_source']
         and contract['installed']==interface['installed'],'CONTROLLER_BINDING_CHANGED')
    source = checked(interface['original_parent_source'])
    syntax = ast.parse(source.read_text())
    functions = [node for node in syntax.body if isinstance(node,ast.FunctionDef) and node.name in CALLBACKS]
    need({node.name for node in functions}==set(CALLBACKS),'ORIGINAL_PARENT_HOOKS_CHANGED')
    namespace = dict(globals(),MONTH=month,DAY=day,CONTRACT=CONTRACT)
    exec(compile(ast.Module(body=functions,type_ignores=[]),str(source),'exec'),namespace)
    return SimpleNamespace(**{k:namespace[k] for k in CALLBACKS})


def read_only_pair(artifact):
    p = Path(artifact).resolve()
    need(p.name=='PREFLIGHT.json' and
         p.parent.parent.parent==MONTHLY.parent/'daily6','PUBLISHED_DAILY_PREFLIGHT_REQUIRED')
    me = pin(HERE/'PAIR_INTERFACE.json')
    interface = read(checked(me))
    month_control = read(checked(interface['month_control']))
    peer = read(p)
    pairing = peer['pair_interface']
    day = pairing['daily']
    need(peer['status']=='PASS_EXACT_NEXT_DAILY6_READ_ONLY_NATIVE_PLAN'
         and pairing['status']=='PAIR_INTERFACES_COMPATIBLE'
         and pairing['monthly_control']==interface['month_control']
         and not peer['production_started'] and not peer['production_lock_opened']
         and pairing['distinct_private_locks'] and pairing['distinct_outputs_and_private_state']
         and pairing['identical_original_lock'] and pairing['identical_installed_runtime']
         and not pairing['prepared_payload_overlap'] and pairing['shared_control']['inherits_parent_held_fd']
         and not pairing['shared_control']['slot_issued']
         and peer['original_plan']['installed']==month_control['installed'],'PUBLISHED_DAILY_PREFLIGHT_WRONG_PAIR')
    old = {'pair':[day['scope'],MONTH],'daily':day,'month':interface['monthly'],'installed':interface['installed'],
           'original_parent_source':interface['original_parent_source']}
    engine = hooks(interface,old)
    need(all(callable(getattr(engine,k)) for k in CALLBACKS),'NATIVE_CONTROLLER_HOOKS_NOT_READ_BACK')
    return {'status':'EXACT_PEER_PREFLIGHT_CONNECTED_TO_PROVEN_CONTROLLER_INTERFACE','pair':old['pair'],
            'read_only_daily_preflight':pin(p),'monthly_interface':me,'original_parent':interface['original_parent_source'],
            'two_private_locks':[day['private_lock'],interface['monthly']['private_lock']],
            'shared_production_lock':str(REAL_LOCK),'native_hooks':list(CALLBACKS),
            'need_before_real_release':['Daily exact inherited launcher and published paired binding',
                                       'Controller context and current signed queue/order'],
            'real_lock_opened':False,'production_started':False,'formal_write':False}


if __name__=='__main__':
    (source,) = sys.argv[1:]
    print(json.dumps(read_only_pair(source),ensure_ascii=False))
