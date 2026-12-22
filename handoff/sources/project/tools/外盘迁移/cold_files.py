"""Pack verified cold file transfers into a single locked migration transaction per batch."""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
from contextlib import closing
import stat
import subprocess
from tempfile import TemporaryDirectory

from migrate_tree import MIGRATION, ROOT, SOURCE, UUID, volume_guard

EXT = set("csv tsv json jsonl parquet gz npz npy pdf xml tar zip md txt log arrow feather zst htm html".split())
SKIP = re.compile(r"(^|/)(\.|__|venv|test-venv|node_modules|vendor|runtime|site-packages|skills|credentials)|secret|token|password|cookie|private.key|account|凭据|密钥|账户|账号|迁移校验|\.lock", re.I)


def candidates(folder):
    if folder.is_absolute() or '..' in folder.parts or (SOURCE/folder).resolve() != SOURCE/folder:
        raise ValueError(folder)
    for name, dirs, files in os.walk(SOURCE / folder):
        base = Path(name).relative_to(SOURCE)
        dirs[:] = [d for d in dirs if not SKIP.search(str(base/d)) and not (Path(name)/d).is_symlink()]
        for file in files:
            rel = base/file
            if (file in {'AGENTS.md','CLAUDE.md','SKILL.md'} or SKIP.search(str(rel))
                    or rel.suffix[1:].lower() not in EXT):
                continue
            s = (SOURCE/rel).lstat()
            if stat.S_ISREG(s.st_mode) and s.st_nlink == 1 and not s.st_mode & 0o111:
                yield rel


def signature(path):
    with path.open('rb') as stream:
        info = os.fstat(stream.fileno())
        return info.st_size, info.st_mtime_ns, hashlib.file_digest(stream,'sha256').hexdigest()


def check_handles(paths):
    names = {str(path) for path in paths}
    output = subprocess.check_output(['lsof','-nP','-Fn'],text=True,errors='replace')
    occupied = [line[1:] for line in output.splitlines() if line.startswith('n') and line[1:] in names]
    if occupied:
        raise RuntimeError(f'Files in use: {occupied[:3]}')


def sqlite_summary(path):
    for location in {path, path.resolve(strict=True)}:
        if any(os.path.lexists(str(location)+suffix) for suffix in ('-wal','-shm','-journal')):
            raise ValueError(f"SQLite sidecar present: {location}")
    uri = path.absolute().as_uri() + "?mode=ro&immutable=1"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA temp_store=MEMORY")
        if db.execute("PRAGMA integrity_check").fetchall() != [('ok',)]:
            raise ValueError(f"SQLite integrity failure: {path}")
        schema = db.execute("SELECT type,name,sql FROM sqlite_master ORDER BY type,name").fetchall()
        if not schema:
            raise ValueError(f"No schema: {path}")
        counts = {}
        for kind, name, sql in schema:
            if kind == 'table':
                if sql and 'VIRTUAL TABLE' in sql.upper():
                    raise ValueError(f"Unsupported virtual table: {path}")
                quoted = name.replace('"','""')
                counts[name] = db.execute(f'SELECT count(*) FROM "{quoted}"').fetchone()[0]
        return dict(schema_sha256=hashlib.sha256(json.dumps(schema).encode()).hexdigest(), rows=counts)


def transfer(batch, *, archive_databases=False, verify_group=None, reviewed_files=None):
    volume_guard()
    if MIGRATION.resolve(strict=True) != MIGRATION:
        raise RuntimeError('Invalid migration directory')
    fd = os.open(MIGRATION/'.move.lock',os.O_WRONLY | os.O_NOFOLLOW)
    with os.fdopen(fd,'wb') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        volume_guard()
        with TemporaryDirectory(dir=MIGRATION) as temp:
            prepared = []
            databases = {}
            copies = {}
            allowed = {'sqlite','sqlite3'} if archive_databases else EXT
            check_handles(SOURCE / item for item in batch)
            for rel in batch:
                src, dst = SOURCE/rel, ROOT/rel
                reviewed = reviewed_files is not None and rel in reviewed_files
                if (rel.is_absolute() or '..' in rel.parts or src.resolve(strict=True)!=src
                        or dst.resolve()!=dst or (not reviewed and SKIP.search(str(rel))) or rel.suffix[1:].lower() not in allowed):
                    raise ValueError(rel)
                before = src.lstat()
                if not stat.S_ISREG(before.st_mode) or (before.st_nlink!=1 and not reviewed) or before.st_dev!=SOURCE.stat().st_dev:
                    raise ValueError(src)
                backup = src.with_name('.'+src.name+'.迁移校验.本机')
                if os.path.lexists(backup):
                    raise FileExistsError(backup)
                original = signature(src)
                if archive_databases:
                    databases[src] = sqlite_summary(src)
                dst.parent.mkdir(parents=True,exist_ok=True)
                if dst.parent.stat().st_dev!=ROOT.stat().st_dev:
                    raise RuntimeError(dst)
                key = (before.st_dev, before.st_ino)
                if key in copies and not dst.exists():
                    os.link(copies[key], dst)
                if not dst.exists():
                    stage = Path(temp)/'copy'
                    shutil.copy2(src,stage)
                    with stage.open('rb') as stream:
                        os.fsync(stream.fileno())
                    os.link(stage,dst)
                    stage.unlink()
                if key in copies and not dst.samefile(copies[key]):
                    raise ValueError(f"Lost hardlink: {dst}")
                copies[key] = dst
                if signature(dst)!=original:
                    raise ValueError(f'Conflicting copy: {dst}')
                prepared.append((src,dst,backup,before.st_ino,original))
            check_handles(row[0] for row in prepared)
            volume_guard()
            switched = []
            receipts = []
            try:
                for src,dst,backup,inode,sig in prepared:
                    if src.lstat().st_ino!=inode or signature(src)!=sig:
                        raise ValueError(src)
                    src.rename(backup)
                    switched.append((src,dst,backup))
                    src.symlink_to(dst)
                    if src.resolve(strict=True)!=dst or signature(src)!=sig or signature(backup)!=sig:
                        raise ValueError(src)
                    receipts.append(dict(path=str(src.relative_to(SOURCE)),destination=str(dst),
                        source_backup=str(backup),volume_uuid=UUID,original_path_verified=True,
                        checksum_comparison='sha256_verified_old_and_new',sha256=sig[2],mtime_ns=sig[1],size=sig[0]))
                    if archive_databases:
                        if sqlite_summary(src) != databases[src]:
                            raise ValueError(f"SQLite readback differs: {src}")
                        receipts[-1]['sqlite_readback'] = databases[src]
                if verify_group is not None:
                    verify_group([src for src,_,_ in switched])
                check_handles(b for _,_,b in switched)
                volume_guard()
            except BaseException:
                for src,dst,backup in reversed(switched):
                    if not os.path.lexists(src) or (src.is_symlink() and src.readlink()==dst):
                        backup.replace(src)
                raise
            with (MIGRATION/'已迁移.jsonl').open('a',encoding='utf8') as stream:
                fcntl.flock(stream,fcntl.LOCK_EX)
                stream.writelines(json.dumps(item,ensure_ascii=False)+'\n' for item in receipts)
                stream.flush()
                os.fsync(stream.fileno())
            volume_guard()
            check_handles(b for _,_,b in switched)
            for src,dst,backup,_,sig in prepared:
                if src.resolve(strict=True)!=dst or signature(backup)!=sig or signature(dst)!=sig:
                    raise ValueError(backup)
                backup.unlink()
