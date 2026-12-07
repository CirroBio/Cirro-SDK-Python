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
from contextlib import contextmanager
from dataclasses import dataclass, field, asdict
from pathlib import Path
from typing import Dict, Optional, Iterator

from cirro.backup.scan import NOTE_NAME, LOCK_NAME

NOTE_VERSION = 4
# Written by the Cirro Uploader app for Open OnDemand before the engine moved into the SDK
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
    # The upload while it hasn't finished: {"files": [...], "uploaded": {path: fp}}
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


def read_raw(root: Path) -> Dict:
    path = note_path(root)
    try:
        raw = json.loads(path.read_text())
    except (OSError, ValueError) as err:
        raise BackupError(f"Can't read {path}: {err}")
    if not isinstance(raw, dict) or not isinstance(raw.get('version'), int):
        raise BackupError(f"{path} isn't a backup note")
    return raw


def read_note(root: Path) -> Note:
    raw = read_raw(root)
    version = raw['version']
    if version == APP_NOTE_VERSION:
        raise BackupError(f"{root} was backed up by the Cirro Uploader app. "
                          "Run `cirro backup verify` once to bring its note up to date.")
    if version != NOTE_VERSION:
        raise BackupError(f"{note_path(root)} was written by a newer version of cirro; upgrade with "
                          "'pip install cirro --upgrade'")
    try:
        return Note(**{k: raw[k] for k in Note.__dataclass_fields__ if k in raw})
    except TypeError as err:
        raise BackupError(f"{note_path(root)} is incomplete: {err}")


def from_app_note(raw: Dict) -> Note:
    """
    A note from the app's version-3 note. It lists the dataset and freed files but not the
    files backed up, so `files` is left for the caller to fill from Cirro.
    """
    backups = [b for b in raw.get('backups', []) if isinstance(b, dict) and b.get('uploaded_at')]
    if not backups:
        raise BackupError("This folder's note from the Cirro Uploader app lists no finished backup")
    if len(backups) > 1:
        raise BackupError("This folder was backed up by the Cirro Uploader app with updates, which "
                          "`cirro backup` can't convert: a backup here is a single dataset")
    backup = backups[0]
    return Note(
        project_id=backup['project_id'],
        project_name=backup.get('project_name') or backup['project_id'],
        process_id=backup['process_id'],
        dataset={'id': backup['dataset_id'], 'name': backup.get('dataset_name'),
                 'uploaded_at': backup['uploaded_at'], 'uploaded_by': backup.get('uploaded_by')},
        include_hidden=raw.get('include_hidden_dirs') is True,
        freed={path: {'size': v.get('size'), 'freed_at': v.get('freed_at'), 'freed_by': v.get('freed_by')}
               for path, v in (raw.get('offloaded') or {}).items() if isinstance(v, dict)}
    )


def write_note(root: Path, note: Note):
    """Replace the note in one step, so a reader never sees half of it."""
    path = note_path(root)
    tmp = path.with_name(f'{NOTE_NAME}.{os.getpid()}.tmp')
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    with os.fdopen(fd, 'w') as handle:
        json.dump({'about': ABOUT, 'version': NOTE_VERSION, **asdict(note)}, handle, indent=1)
    os.replace(tmp, path)


@contextmanager
def locked(root: Path) -> Iterator[None]:
    """
    Hold the folder's lock for the duration, so two commands never change one folder at once.

    fcntl.lockf locks are forwarded to the server on NFS, so they hold across cluster nodes.
    """
    fd = os.open(Path(root, LOCK_NAME), os.O_RDWR | os.O_CREAT, 0o644)
    try:
        try:
            fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise BackupError(f"Another cirro backup command is working on {root}; try again when it finishes")
        yield
    finally:
        os.close(fd)
