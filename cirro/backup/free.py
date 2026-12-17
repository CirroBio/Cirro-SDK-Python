"""
Free local space for files that are safely in Cirro.

`free_file` is the only code that deletes a user's file. Everything else only chooses which
files to offer it, and it checks each one again itself, at the moment of deleting.
"""
import os
import stat
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple

from cirro_api_client.v1.models import Status

from cirro.backup.engine import Say, compare, file_states, local_user, selected, subpaths
from cirro.backup.note import BackupError, find_root, locked, read_note, write_note
from cirro.backup.remote import CirroRemote, NotInCirro
from cirro.backup.scan import fingerprint, scan_folder

# Files freed between saves of the note
SAVE_EVERY_FILES = 100

# Why `free_file` kept a file
KEPT_REASONS = {
    'changed': 'it changed since it was checked',
    'link': "it's a link; the file it points to is left alone",
    'hard_link': 'it has other hard links, so deleting it frees no space',
    'differs': "it doesn't match Cirro",
    'unavailable': 'Cirro has no checksum to compare it with',
    'absent': "it can't be found in Cirro",
    'not_deleted': "it couldn't be deleted"
}


@dataclass
class FreePlan:
    root: Path
    dataset: Dict
    files: Dict[str, List[int]]  # path -> fingerprint when it was offered
    created_by: str
    retention_days: int

    @property
    def size(self) -> int:
        return sum(fp[0] for fp in self.files.values())


@dataclass
class FreeResult:
    freed: List[str] = field(default_factory=list)
    freed_bytes: int = 0
    kept: Dict[str, str] = field(default_factory=dict)  # path -> key of KEPT_REASONS


def free_file(path: Path, confirmed_fp: List[int], cirro_checksum: Callable[[], Optional[Tuple[str, str]]]) -> str:
    """
    Delete one local file if, at this moment, it is the regular, singly linked file the user
    confirmed and its checksum matches its copy in Cirro. Returns "freed", or a key of
    KEPT_REASONS saying why it was kept.
    """
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return 'changed'
    if stat.S_ISLNK(st.st_mode):
        return 'link'
    if not stat.S_ISREG(st.st_mode) or fingerprint(st) != confirmed_fp:
        return 'changed'
    if st.st_nlink > 1:
        return 'hard_link'
    try:
        checksum = cirro_checksum()
    except NotInCirro:
        return 'absent'
    # compare() hashes the file, then checks its fingerprint again, so an edit made while
    # hashing keeps it
    outcome = compare(path, confirmed_fp, checksum)
    if outcome != 'match':
        return outcome
    try:
        os.unlink(path)
    except OSError:
        return 'not_deleted'
    return 'freed'


def plan_free(remote: CirroRemote, paths: List[Path]) -> FreePlan:
    """The synced files under `paths` (all in one backed-up folder) that `free` would delete."""
    root = find_root(paths[0])
    subs = subpaths(root, paths)
    with locked(root):
        note = read_note(root)
        _check_finished(remote, note)
        states = file_states(scan_folder(root, note.include_hidden), note)
    files = {p: note.files[p]['fp'] for p, state in states.items() if state == 'synced' and selected(p, subs)}
    return FreePlan(root=root, dataset=note.dataset, files=files,
                    created_by=remote.dataset_creator(note.project_id, note.dataset['id']),
                    retention_days=remote.retention_days(note.project_id))


def free(remote: CirroRemote, plan: FreePlan, say: Say = print) -> FreeResult:
    """Delete the planned files one at a time with `free_file`, and record each freed one in the note."""
    root = plan.root
    result = FreeResult()
    with locked(root):
        note = read_note(root)
        if note.dataset['id'] != plan.dataset['id']:
            raise BackupError(f"{root} is now backed up to a different dataset; run the command again")
        _check_finished(remote, note)
        user = local_user()
        try:
            for i, (rel, fp) in enumerate(sorted(plan.files.items()), 1):
                path = root / rel
                mode, gid = _permissions(path)
                outcome = free_file(path, fp, lambda: remote.checksum(note.project_id, note.dataset['id'], rel))
                if outcome != 'freed':
                    result.kept[rel] = outcome
                    continue
                note.freed[rel] = {'size': fp[0], 'mode': mode, 'gid': gid, 'freed_by': user,
                                   'freed_at': datetime.now(timezone.utc).isoformat(timespec='seconds')}
                result.freed.append(rel)
                result.freed_bytes += fp[0]
                if i % SAVE_EVERY_FILES == 0:
                    write_note(root, note)
                    say(f"Checked {i:,} of {len(plan.files):,} files")
        finally:
            write_note(root, note)
            _remove_emptied_folders(root, result.freed)
    return result


def _permissions(path: Path) -> Tuple[Optional[int], Optional[int]]:
    """The permission bits and group to give the file back when it is restored"""
    try:
        st = os.lstat(path)
    except OSError:
        return None, None
    return stat.S_IMODE(st.st_mode), st.st_gid


def _check_finished(remote: CirroRemote, note) -> None:
    """Only a dataset Cirro has finished taking in can hold the only copy of a file."""
    if note.pending:
        raise BackupError(f"The upload into dataset {note.dataset['id']} didn't finish; "
                          "finish it with `cirro backup create` first")
    status = remote.dataset_status(note.project_id, note.dataset['id'])
    if status is None:
        raise BackupError(f"This folder's dataset, {note.dataset['name']} ({note.dataset['id']}), was deleted in Cirro")
    if status != Status.COMPLETED:
        raise BackupError(f"Dataset {note.dataset['name']} ({note.dataset['id']}) is {status.value} in Cirro, "
                          "not COMPLETED, so its files can't be freed yet")


def _remove_emptied_folders(root: Path, freed: List[str]) -> None:
    """Remove folders that freeing left empty; never the backed-up folder itself."""
    folders = {parent for rel in freed for parent in (root / rel).parents if root in parent.parents}
    for folder in sorted(folders, key=lambda p: len(p.parts), reverse=True):
        try:
            folder.rmdir()
        except OSError:  # still holds files that stayed, or isn't ours to remove
            pass
