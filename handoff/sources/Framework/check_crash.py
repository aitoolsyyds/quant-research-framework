"""Kill a disposable writer after linking but before final source validation."""
from pathlib import Path
from tempfile import TemporaryDirectory
import subprocess,sys,os
import journal,receipt,read_guard
from unittest.mock import patch
previous={'checked':'2019-02-01','task':'previous'}
new={'checked':'2019-02-02','task':'refresh'}
if len(sys.argv)>1:
    root=Path(sys.argv[1])
    mode=sys.argv[2]
    source=root/'rights'
    unlink=Path.unlink
    def commit(path,*args,**kw):
        unlink(path,*args,**kw)
        if path.suffix=='.part' and mode=='after':os._exit(72)
    link=os.link
    def cut(a,b):
        link(a,b)
        if mode=='before' and b.suffix=='.json':
            if mode=='before':source.write_bytes(b'no!')
            os._exit(72)
    with patch.object(journal,'check',return_value=root),patch.object(os,'link',cut),patch.object(Path,'unlink',commit),read_guard.capture():
        assert receipt.raw_file(root,'rights')==b'yes'
        journal.save(new)
else:
    for mode in ['before','after']:
        with TemporaryDirectory(dir=Path.cwd()) as tmp,patch.object(journal,'check',return_value=Path(tmp)):
            root=Path(tmp)
            source=root/'rights'
            source.write_bytes(b'yes')
            journal.save(previous)
            def run(test):
                return subprocess.run([sys.executable,'-B',__file__,tmp,test],timeout=10).returncode
            assert run(mode)==72
            if mode=='before':
                assert source.read_bytes()==b'no!'
                assert journal.history()==[previous], 'unvalidated receipt visible after crash'
                source.write_bytes(b'yes')
                assert run('recover')==0
            assert journal.history()==[previous,new]
            try:journal.save(new)
            except FileExistsError:pass
            else:raise AssertionError('duplicate')
            assert journal.history()==[previous,new]
            print(mode,'isolated hard exit, exact history, retry and original verified')
