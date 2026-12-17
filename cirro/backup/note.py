"""
The note at the root of a backed-up folder, `.cirro-backup.json`.

It is the folder's one local record of its backup: the project, the dataset, and each file's
fingerprint when its checksum last matched Cirro. Anyone who can write to the folder can
edit it, so it is kept for speed and never trusted on its own: freeing a file compares its
checksum with Cirro at that moment.
"""
import fcntl
import json
import os
import threading
from contextlib import contextmanager
from dataclasses import dataclass, field, asdict
from pathlib import Path
from typing import Dict, Optional, Iterator

from cirro.backup.scan import NOTE_NAME, LOCK_NAME

NOTE_VERSION = 4
# Written by the Cirro Uploader app for Open OnDemand, in a layout of its own
APP_NOTE_VERSION = 3
ABOUT = ("Where this folder is backed up in Cirro, written by `cirro backup`. "
         "Files are only ever deleted after their checksum matches Cirro.")


class BackupError(Exception):
    """A backup command can't go ahead; the message says why and what to do."""


@dataclass
class Note:
    project_id: str
    project_name: str
    process_id: str
    # {"id", "name", "uploaded_at", "uploaded_by"}; uploaded_at is None until every file is sent
    dataset: Dict
    include_hidden: bool = False
    # path -> {"size", "fp"}; fp is None until the file's checksum matches Cirro
    files: Dict[str, Dict] = field(default_factory=dict)
    # path -> {"size", ...}: files deleted here because Cirro holds them
    freed: Dict[str, Dict] = field(default_factory=dict)
    # The upload while it hasn't finished: {"files": {path: size}, "uploaded": {path: fp}}
    pending: Optional[Dict] = None


def note_path(root: Path) -> Path:
    return Path(root, NOTE_NAME)


def find_root(path: Path) -> Path:
    """The backed-up folder that holds `path`: the nearest folder at or above it with a note."""
    path = Path(path).resolve()
    for folder in (path, *path.parents):
        if note_path(folder).is_file():
            return folder
    raise BackupError(f"{path} isn't inside a backed-up folder. Back it up with `cirro backup create`.")


def read_note(root: Path) -> Note:
    path = note_path(root)
    try:
        raw = json.loads(path.read_text())
    except (OSError, ValueError) as err:
        raise BackupError(f"Can't read {path}: {err}")
    if not isinstance(raw, dict) or not isinstance(raw.get('version'), int):
        raise BackupError(f"{path} isn't a backup note")
    version = raw['version']
    if version == APP_NOTE_VERSION:
        raise BackupError(f"{root} was backed up by the Cirro Uploader app; `cirro backup` can't read its backups. "
                          "Use the app for this folder.")
    if version != NOTE_VERSION:
        raise BackupError(f"{path} was written by a newer version of cirro; upgrade with "
                          "'pip install cirro --upgrade'")
    try:
        return Note(**{k: raw[k] for k in Note.__dataclass_fields__ if k in raw})
    except TypeError as err:
        raise BackupError(f"{path} is incomplete: {err}")


def write_note(root: Path, note: Note):
    """Replace the note in one step, so a reader never sees half of it."""
    path = note_path(root)
    tmp = path.with_name(f'{NOTE_NAME}.{os.getpid()}.tmp')
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    with os.fdopen(fd, 'w') as handle:
        json.dump({'about': ABOUT, 'version': NOTE_VERSION, **asdict(note)}, handle, indent=1)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)
    # The note records which files were freed, so the rename must survive a power cut too
    folder_fd = os.open(root, os.O_RDONLY)
    try:
        os.fsync(folder_fd)
    finally:
        os.close(folder_fd)


# fcntl locks belong to a process, so threads in one process (as in the app) also take one of these
_THREAD_LOCKS: Dict[Path, threading.Lock] = {}
_THREAD_LOCKS_LOCK = threading.Lock()


def _open_lock(path: Path) -> int:
    try:
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        return os.open(path, os.O_RDWR)
    # Locking needs write access, so whoever can write to the folder can write to its lock file
    os.fchmod(fd, path.parent.stat().st_mode & 0o666)
    return fd


@contextmanager
def locked(root: Path) -> Iterator[None]:
    """
    Hold the folder's lock for the duration, so two commands never change one folder at once.

    fcntl.lockf locks are forwarded to the server on NFS, so they hold across cluster nodes.
    """
    lock_path = Path(root, LOCK_NAME).resolve()
    with _THREAD_LOCKS_LOCK:
        thread_lock = _THREAD_LOCKS.setdefault(lock_path, threading.Lock())
    if not thread_lock.acquire(blocking=False):
        raise BackupError(f"Another cirro backup command is working on {root}; try again when it finishes")
    try:
        with _process_lock(lock_path, root):
            yield
    finally:
        thread_lock.release()


@contextmanager
def _process_lock(lock_path: Path, root: Path) -> Iterator[None]:
    try:
        fd = _open_lock(lock_path)
    except OSError as err:
        raise BackupError(f"Can't open {lock_path}: {err.strerror}. This command needs to write to the folder.")
    try:
        try:
            fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except (BlockingIOError, PermissionError):  # POSIX allows either for a lock held elsewhere
            raise BackupError(f"Another cirro backup command is working on {root}; try again when it finishes")
        except OSError as err:
            raise BackupError(f"Can't lock {lock_path}: {err.strerror}")
        yield
    finally:
        os.close(fd)
