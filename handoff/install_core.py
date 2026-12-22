"""Create a fresh CPython 3.12 Linux x86_64 venv. Never imports business code."""
import argparse,hashlib,json,os,platform,subprocess,sys,urllib.request,urllib.parse,venv
from pathlib import Path
def need(ok):
    if not ok:raise SystemExit('Environment, wheel, checksum or installation precondition failed.')
class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):return None
def main():
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument('destination',type=Path,help='new empty path outside source root')
    cli.add_argument('--allow-pypi',action='store_true',help='fetch only approved locked wheels from files.pythonhosted.org')
    args=cli.parse_args()
    if not args.allow_pypi:raise SystemExit('Paused. No downloads without explicit --allow-pypi.')
    base=Path(os.path.abspath(__file__)).parent
    root=Path(os.path.abspath(args.destination))
    need(not root.is_relative_to(base) and all(not d.is_symlink() and d.is_dir() for d in root.parents))
    need(sys.version_info[:2]==(3,12) and sys.platform=='linux' and platform.machine()=='x86_64' and platform.python_implementation()=='CPython')
    lock=base/'core-wheels.lock.json'
    need(not lock.is_symlink())
    rows=json.loads(lock.read_bytes())
    need([d['name'] for d in rows]==['pip','numpy','pyarrow','duckdb'])
    root.mkdir(mode=0o700)
    cache=root/'wheels';cache.mkdir()
    tmp=root/'tmp';tmp.mkdir()
    client=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
    for d in rows:
        u=urllib.parse.urlsplit(d['url'])
        filename=d['filename']
        need(u.scheme=='https' and u.netloc=='files.pythonhosted.org' and not u.query and not u.fragment and
             Path(filename).name==filename==u.path.split('/')[-1] and filename.endswith('.whl') and d['size']<200000000)
        with client.open(d['url'],timeout=90) as response:blob=response.read(d['size']+1)
        need(len(blob)==d['size'] and hashlib.sha256(blob).hexdigest()==d['sha256'])
        with (cache/filename).open('xb') as out:out.write(blob)
        print('verified',filename,flush=True)
    env=root/'venv'
    venv.EnvBuilder(with_pip=False,symlinks=False).create(env)
    python=env/'bin/python'
    req=root/'core.lock'
    req.write_text(''.join(f"{d['name']}=={d['version']} --hash=sha256:{d['sha256']}\n" for d in rows[1:]))
    clean=dict(HOME=str(root),TMPDIR=str(tmp),PATH='/usr/bin:/bin',PIP_CONFIG_FILE=os.devnull,LANG='C.UTF-8')
    def invoke(*cmd):
        subprocess.run([str(python),'-I','-B',*cmd],cwd=root,check=True,env=clean)
    runner="import sys,runpy;sys.path.insert(0,sys.argv.pop(1));runpy.run_module('pip',run_name='__main__')"
    invoke('-c',runner,str(cache/rows[0]['filename']),'--isolated','--disable-pip-version-check','--no-cache-dir','install',
           '--no-index','--no-user','--no-deps','--no-compile','--only-binary=:all:','--require-hashes','--find-links',str(cache),'-r',str(req))
    invoke('-c',"import importlib.metadata as md,sys,json;d=json.loads(sys.argv[1]);print({k:md.version(k) for k in d});sys.exit(int(any(md.version(k)!=v for k,v in d.items())))",json.dumps({d['name']:d['version'] for d in rows[1:]}))
    print('Installed only. No strategies, data, services or schedules.')
if __name__=='__main__':main()
