"""Read-only capacity gate for Globenic r5. No auth, installs, or output creation."""
from pathlib import Path
import json,os,subprocess,shutil,stat,sys
OUTPUT=522703679488
CACHE=172859195392
HIST_TEMP=13798731776
BUDGET=800000000000
def host_disk():
 script=r"""
$ErrorActionPreference='Stop'
$rows=@(Get-ChildItem -LiteralPath 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Lxss' | Get-ItemProperty | Where-Object {$_.DistributionName -eq $env:WSL_DISTRO_NAME})
if($rows.Count -ne 1){throw 'Ambiguous WSL distribution'}
$base=$rows[0].BasePath
$vhd=@(Get-ChildItem -LiteralPath $base -Filter '*.vhdx' -File)
if($vhd.Count -ne 1){throw 'Cannot identify physical VHDX location'}
$vol=Get-Volume -FilePath $vhd[0].FullName
if(!$vol.DriveLetter -or $vol.HealthStatus -ne 'Healthy'){throw 'Host disk unavailable'}
@{drive=[string]$vol.DriveLetter;free=[int64]$vol.SizeRemaining;vhd_bytes=[int64]$vhd[0].Length}|ConvertTo-Json -Compress
"""
 exe='/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe'
 if not Path(exe).exists():exe=shutil.which('powershell.exe')
 if not exe:raise RuntimeError('Windows interop required for WSL capacity verification')
 return json.loads(subprocess.check_output([exe,'-NoProfile','-NonInteractive','-Command',script],cwd='/mnt/c',timeout=30,env=dict(os.environ,WSLENV='WSL_DISTRO_NAME/w')))
def credit(path,ceiling):
 # Only bytes already allocated inside this release. No external hardlinks or other mounts.
 if not path.is_dir() or path.is_symlink() or path.stat().st_dev!=path.parent.stat().st_dev:return 0
 total=0;device=path.stat().st_dev
 for base,dirs,files in os.walk(path,followlinks=False):
  dirs[:]=[n for n in dirs if not (Path(base)/n).is_symlink() and (Path(base)/n).stat().st_dev==device]
  for n in files:
   if n.endswith(('.partial','.download')):continue
   t=(Path(base)/n).lstat()
   if t.st_dev==device and stat.S_ISREG(t.st_mode) and t.st_nlink==1:
    total+=min(t.st_blocks*512,(t.st_size+4095)//4096*4096)
 return min(total,ceiling)
def measure(root):
 root=root.absolute()
 if root.resolve()!=root:raise ValueError('choose a local non-symlink destination')
 parent=next(p for p in (root,*root.parents) if p.exists())
 guest=shutil.disk_usage(parent).free
 if os.statvfs(parent).f_frsize!=4096:raise ValueError('r5 storage budget requires 4096-byte filesystem blocks')
 wsl='microsoft' in os.uname().release.lower() or 'WSL_DISTRO_NAME' in os.environ
 host=None
 if wsl:
  if parent.stat().st_dev!=Path('/').stat().st_dev:raise ValueError('WSL capacity check supports the distro filesystem only. Use native Linux for another volume.')
  host=host_disk()
 marker=root/'PAUSED.json'
 used=0
 if marker.is_file() and not marker.is_symlink() and json.loads(marker.read_text())=={'id':'Globenic-20261222-r5','state':'paused'}:
  used=credit(root/'restored',OUTPUT)+credit(root/'snapshot',CACHE)
 free=min(guest,host['free']) if host else guest
 needed=BUDGET-used
 return dict(guest_free=guest,host=host,effective_free=free,budget=BUDGET,allocated_credit=used,required_free=needed,shortfall=max(0,needed-free),allowed=free>=needed,output_4k=OUTPUT,archive_4k_bound=CACHE,history_scratch=HIST_TEMP,conservative_subtotal=OUTPUT+CACHE+HIST_TEMP,reserve=BUDGET-OUTPUT-CACHE-HIST_TEMP)
def check(root):
 r=measure(root);print(json.dumps(r),flush=True)
 if not r['allowed']:raise SystemExit('Insufficient physical or guest capacity. Preserve this target. Use --sample or retry with sufficient free space.')
if __name__=='__main__':check(Path(sys.argv[1]))
