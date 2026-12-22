"""One-job exact file Read allowlist over the installed subscription router."""
import hashlib
import pathlib
import runpy
import sys

HOME = pathlib.Path(__file__).resolve().parent
NUM = HOME.parent
BOARD = NUM.parents[1]
PROJECT = BOARD.parent
CTL = BOARD/'中控/新中控接手_2026-12-01'
ROUTER = pathlib.Path('/Users/LOCAL_USER/.codex/skills/local-agent-router/scripts/dispatch.py')
MODEL = 'claude-sonnet-5-5'
SOURCES = {
    NUM/'D_History2全拦状态诊断_v85/conditional_reference_proposal.json': '95ea23751eb80132db556c25a043cf322a5441ecf6ee25678e02dadddf5e2d56',
    NUM/'D_History2四锚点生产接入_v83/history2.py': '015c0cc64975d42d67978781dda3a5c61c63e8c942c68442e63e9a69653b8d84',
    NUM/'D_历史供给依赖门修复_v81/history_provider.py': 'bec02207f4fb54c714bc4c504578a607749759b53b46af199efbef3557eddf97',
    CTL/'HISTORY2可观测参考子池版本_事前配置_v1.json': '3b437bd70a2797d6cec53d3797d4289e911b181d630846fd5245b6bcfedaf524',
}


def main():
    sys.path.insert(0,str(ROUTER.parent))
    ns = runpy.run_path(str(ROUTER),run_name='_b83_frozen_router')
    env = ns['main'].__globals__
    command = env['command']
    def restricted(req):
        if not (req['provider']=='claude' and req['model']==MODEL and
                req['access']=='read' and req['cwd']==str(PROJECT) and not req.get('read_dirs')):
            raise ValueError('B83_EXACT_CLAUDE_SUBSCRIPTION_PROJECT_READ')
        for path,digest in SOURCES.items():
            if not(path.is_relative_to(PROJECT) and path.resolve()==path and hashlib.sha256(path.read_bytes()).hexdigest()==digest):
                raise ValueError('B83_APPROVED_REVIEW_TEXT_DRIFT')
        argv,prompt=command(req)
        argv[argv.index('--tools')+1]='Read'
        argv[argv.index('--permission-mode')+1]='dontAsk'
        argv+=['--allowedTools',*(f'Read(/{path})' for path in SOURCES)]
        exact='\n'.join(str(p) for p in SOURCES)
        return argv, f'{prompt}\n\nExact original paths, all read-only:\n{exact}\n'
    env['__file__']=str(pathlib.Path(__file__).resolve())
    env['command']=restricted
    env['main']()


if __name__=='__main__':
    main()
