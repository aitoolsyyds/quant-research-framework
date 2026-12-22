"""Simulate loss of permission after evaluation without changing a single file."""
from datetime import datetime,timezone
from tempfile import TemporaryDirectory
from unittest.mock import patch
from pathlib import Path
import os
import journal,read_guard

def exercise(screen,expected,registry,key,clock,expiry):
    real=os.link
    with TemporaryDirectory(dir=Path.cwd()) as tmp,patch.object(journal,'check',return_value=Path(tmp)):
        for mode in ('expiry','withdraw','restore'):
            stamp=[clock.utcnow()]
            def link(a,b):
                real(a,b)
                if mode=='withdraw':registry.pop(key)
                if mode=='expiry':stamp[0]=datetime.fromisoformat(expiry.replace('Z','+00:00'))
            with patch.object(clock,'utcnow',side_effect=lambda:stamp[0]),patch.dict(registry),patch.object(os,'link',link),read_guard.capture():
                result=screen()
                assert result==expected
                event=dict(checked=stamp[0].isoformat(),task='temporary',version=result['version'])
                try:journal.save(event)
                except OSError:
                    assert mode!='restore'
                else:
                    assert mode=='restore',('unexpected release after evaluation',mode,key)
                assert journal.history()==([event] if mode=='restore' else [])
                assert not list(Path(tmp).glob('*.part'))
