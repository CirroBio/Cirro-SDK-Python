"""
Put files back from Cirro: freed files into their backed-up folder, or a whole dataset into a new one.
"""
import os
import shutil
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

from cirro.backup.engine import Say, compare, file_states, selected, subpaths
from cirro.backup.note import BackupError, Note, find_root, locked, read_note, write_note
from cirro.backup.remote import CirroRemote, NotInCirro
from cirro.backup.scan import fingerprint, scan_folder

# Files downloaded at a time; each batch is checked and moved into place before the next
DOWNLOAD_BATCH_FILES = 100
# Downloads land in a new folder named this, inside the destination so they can be moved into
# place in one step; names starting with .cirro-backup. are never backed up
DOWNLOAD_FOLDER_PREFIX = '.cirro-backup.restoring-'

NOT_RESTORED_REASONS = {
    'exists': 'a file is already there',
    'outside': 'a linked folder on the way leads outside the destination',
    'differs': "the download didn't match Cirro's checksum",
    'unavailable': 'Cirro has no checksum to check the download against',
    'absent': "it can't be found in Cirro",
    'changed': 'the download changed while being checked'
}


@dataclass
class RestoreResult:
    restored: List[str] = field(default_factory=list)
    restored_bytes: int = 0
    not_restored: Dict[str, str] = field(default_factory=dict)  # path -> key of NOT_RESTORED_REASONS


def restore(remote: CirroRemote, paths: List[Path], include_missing: bool = False, to: Optional[Path] = None,
            say: Say = print) -> RestoreResult:
    """
    Download the freed files under `paths` (all in one backed-up folder), and the missing ones
    if named one by one in `paths` or with `include_missing`. In place, they get their recorded mode and group
    back and the note records them; with `to`, they go under that folder instead.
    """
    root = find_root(paths[0])
    subs = subpaths(root, paths)
    with locked(root):
        note = read_note(root)
        if note.pending:
            raise BackupError(f"The upload into dataset {note.dataset['id']} didn't finish; "
                              "finish it with `cirro backup create` first")
        if remote.dataset_status(note.project_id, note.dataset['id']) is None:
            raise BackupError(f"This folder's dataset, {note.dataset['name']} ({note.dataset['id']}), "
                              "was deleted in Cirro")
        states = file_states(scan_folder(root, note.include_hidden), note)
        wanted = {p: state for p, state in states.items() if state in ('freed', 'missing') and selected(p, subs)}
        files = sorted(p for p, state in wanted.items()
                       if state == 'freed' or include_missing or p in subs)
        sizes = {p: (note.freed.get(p) or note.files[p])['size'] for p in files}
        in_place = to is None
        result = _download_into(remote, note.project_id, note.dataset['id'], sizes, Path(to or root), say,
                                on_restored=_record_in(root, note) if in_place else None)
        if in_place:
            write_note(root, note)
    return result


def restore_dataset(remote: CirroRemote, dataset_id: str, to: Path, say: Say = print) -> RestoreResult:
    """Download every file of a dataset into `to`, for a backed-up folder that no longer exists."""
    project_id, _ = remote.find_dataset(dataset_id)
    sizes = remote.list_files(project_id, dataset_id)
    return _download_into(remote, project_id, dataset_id, sizes, to, say, on_restored=None)


def _record_in(root: Path, note: Note):
    """Give a file restored in place its recorded mode and group back, and record it as backed up."""
    def record(rel: str, path: Path):
        freed = note.freed.pop(rel, {})
        if freed.get('mode') is not None:
            os.chmod(path, freed['mode'])
        gid = freed.get('gid')
        if gid is None or gid not in (os.getegid(), *os.getgroups()):
            gid = path.parent.stat().st_gid
        try:
            os.chown(path, -1, gid)
        except PermissionError:  # not in the parent folder's group either: keep the user's own
            pass
        # Its checksum was just compared with Cirro's
        note.files[rel]['fp'] = fingerprint(path.stat())
    return record


def _download_into(remote: CirroRemote, project_id: str, dataset_id: str, sizes: Dict[str, int], destination: Path,
                   say: Say, on_restored) -> RestoreResult:
    destination.mkdir(parents=True, exist_ok=True)
    result = RestoreResult()
    todo = []
    for rel in sorted(sizes):
        why = _blocked(destination, rel)
        if why:
            result.not_restored[rel] = why
        else:
            todo.append(rel)
    needed = sum(sizes[rel] for rel in todo)
    free_space = shutil.disk_usage(destination).free
    if needed > free_space:
        raise BackupError(f"Restoring {len(todo):,} files needs {needed:,} bytes, but {destination} has only "
                          f"{free_space:,} free. Restore fewer files at a time, or choose another place with --to.")

    downloads = Path(tempfile.mkdtemp(dir=destination, prefix=DOWNLOAD_FOLDER_PREFIX))
    try:
        for start in range(0, len(todo), DOWNLOAD_BATCH_FILES):
            batch = todo[start:start + DOWNLOAD_BATCH_FILES]
            for rel, downloaded in remote.download(project_id, dataset_id, batch, downloads).items():
                outcome = _place(remote, project_id, dataset_id, rel, downloaded, destination)
                if outcome != 'restored':
                    result.not_restored[rel] = outcome
                    continue
                if on_restored:
                    on_restored(rel, destination / rel)
                result.restored.append(rel)
                result.restored_bytes += sizes[rel]
            say(f"{start + len(batch):,} of {len(todo):,} files done")
    finally:
        shutil.rmtree(downloads, ignore_errors=True)
    return result


def _blocked(destination: Path, rel: str) -> Optional[str]:
    """Why a file can't be put at `rel` under `destination`, or None if it can"""
    target = destination / rel
    if os.path.lexists(target):
        return 'exists'
    # A linked folder on the way could point anywhere
    if not target.parent.resolve().is_relative_to(destination.resolve()):
        return 'outside'
    return None


def _place(remote: CirroRemote, project_id: str, dataset_id: str, rel: str, downloaded: Path,
           destination: Path) -> str:
    """Move a download into place if it matches Cirro's checksum, never over an existing file."""
    try:
        checksum = remote.checksum(project_id, dataset_id, rel)
    except NotInCirro:
        return 'absent'
    outcome = compare(downloaded, fingerprint(downloaded.stat()), checksum)
    if outcome != 'match':
        return outcome
    why = _blocked(destination, rel)
    if why:
        return why
    target = destination / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.link(downloaded, target)  # unlike a rename, fails rather than replace a file that appeared
    except FileExistsError:
        return 'exists'
    os.unlink(downloaded)
    return 'restored'
