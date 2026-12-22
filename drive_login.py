"""Native, read-only Google authorization for the r5 restore. No token import."""
from pathlib import Path
import subprocess, tempfile, os, hashlib,sys,shutil,re
REMOTE='GlobenicRecovery:'
AUDIT_ID='1Z6N7xlmafaCaj5NqsYMeVXBl_ztWqo05'
AUDIT_HASH='bd4315c6a2a20b3c543030247556e8a474eb816fda3f605f54ed6a9fb0d10bf9'
def login():
 os.umask(0o077)
 client=Path(__file__).with_name('desktop-client.id').read_text().strip()
 if not re.fullmatch(r'[0-9]+-[a-z0-9]+\.apps\.googleusercontent\.com',client):raise ValueError('invalid public client ID')
 auth=Path.home()/'.config/GlobenicRestore'
 auth.mkdir(parents=True,exist_ok=True,mode=0o700)
 conf=auth/'globenic-readonly.conf'
 if auth.resolve()!=auth or conf.is_symlink() or auth.stat().st_uid!=os.getuid():raise ValueError('unsafe config')
 exe=shutil.which('rclone')
 if not exe:raise SystemExit('Install official rclone locally before the independent login check.')
 if any(k.startswith(('RCLONE_CONFIG_','RCLONE_DRIVE_')) for k in os.environ):raise SystemExit('Use an isolated shell without rclone overrides.')
 rc=[exe,'--config',str(conf)]
 def probe(args,path):
  subprocess.run([*args,'backend','copyid',REMOTE,AUDIT_ID,str(path),'--retries','3'],check=True,stdin=subprocess.DEVNULL)
  if hashlib.sha256(path.read_bytes()).hexdigest()!=AUDIT_HASH:raise ValueError('wrong Drive audit digest')
 with tempfile.TemporaryDirectory(dir=auth) as td:
  tmp=Path(td)/'native.conf'
  if not conf.exists():
   fresh=[exe,'--config',str(tmp)]
   print('Sign in locally with the invited Google identity. Globenic Quant Migration, read-only Drive. Do not send credentials.',flush=True)
   subprocess.run([*fresh,'config','create',REMOTE[:-1],'drive','client_id',client,'scope','drive.readonly','config_auth_no_browser','true','--no-output'],check=True)
   probe(fresh,Path(td)/'probe')
   tmp.chmod(0o600)
   os.link(tmp,conf)
  else:probe(rc,Path(td)/'probe')
 print('Read-only Drive audit SHA256 verified. No research started.',flush=True)
 return rc
if __name__=='__main__':
 try:login()
 except subprocess.CalledProcessError:sys.exit('Dedicated OAuth or Drive read failed. Keep the Google error code only. No automatic fallback.')
