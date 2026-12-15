"""
Back up a folder to Cirro as one dataset and keep track of it: create, verify and status.
"""
import getpass
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Dict, Iterator, List, Optional, Tuple

from cirro.backup.note import (APP_NOTE_VERSION, BackupError, Note, find_root, from_app_note, locked, note_path,
                               read_note, read_raw, write_note)
from cirro.backup.remote import GENERIC_DATA_TYPE, CirroRemote
from cirro.backup.scan import Scan, fingerprint, scan_folder
from cirro.file_utils import get_checksum

# Files sent per upload call; the note records progress after each batch so a rerun resumes
UPLOAD_BATCH_FILES = 100
# Files checked between saves of the note during verify
CHECK_BATCH_FILES = 100
SAMPLE_SHEET_NAME = 'samplesheet.csv'
# A name no data type is meant for: a type that accepts it accepts any file
MADE_UP_FILE_NAME = 'cirro-backup.no-such-type'

Say = Callable[[str], None]


@dataclass
class FolderStatus:
    root: Path
    note: Note
    states: Dict[str, str]  # path -> synced, changed, new, freed or missing
    sizes: Dict[str, int]
    problems: Dict[str, str]  # path -> why it can't be backed up
    hidden_dirs: List[str]


@dataclass
class VerifyResult:
    root: Path
    outcomes: Counter = field(default_factory=Counter)  # match, differs, unavailable, changed
    missing: List[str] = field(default_factory=list)
    differs: List[str] = field(default_factory=list)
    new: int = 0


def compare(path: Path, fp: List[int], remote: Optional[Tuple[str, str]]) -> str:
    """
    Compare a local file with its checksum in Cirro: "match", "differs", "unavailable" (Cirro has
    no checksum to compare with) or "changed" (the file isn't the one fingerprinted, or changed
    while being read).
    """
    if remote is None:
        return 'unavailable'
    algorithm, value = remote
    try:
        local = get_checksum(path, algorithm)
        if fingerprint(path.stat()) != fp:
            return 'changed'
    except FileNotFoundError:
        return 'changed'
    except RuntimeWarning:  # an algorithm the SDK can't compute
        return 'unavailable'
    return 'match' if local == value else 'differs'


def _compare_batches(remote: CirroRemote, root: Path, note: Note,
                     fps: Dict[str, List[int]]) -> Iterator[List[Tuple[str, str]]]:
    """
    Compare each of these files with its copy in Cirro, `remote.threads` at a time. Yields
    (path, outcome) pairs a batch at a time, so stopping early only waits for one batch.
    """
    def check(rel: str) -> Tuple[str, str]:
        return rel, compare(root / rel, fps[rel], remote.checksum(note.project_id, note.dataset['id'], rel))

    paths = sorted(fps)
    with ThreadPoolExecutor(max_workers=remote.threads) as executor:
        for start in range(0, len(paths), CHECK_BATCH_FILES):
            yield list(executor.map(check, paths[start:start + CHECK_BATCH_FILES]))


def file_states(scan: Scan, note: Note) -> Dict[str, str]:
    states = {}
    for rel, fp in scan.files.items():
        entry = note.files.get(rel)
        states[rel] = 'new' if entry is None else 'synced' if entry['fp'] == fp else 'changed'
    for rel in note.freed:
        states.setdefault(rel, 'freed')
    for rel in note.files:
        states.setdefault(rel, 'missing')
    return states


def _subpath(root: Path, path: Path) -> str:
    sub = Path(path).resolve().relative_to(root).as_posix()
    return '' if sub == '.' else sub


def _under(rel: str, sub: str) -> bool:
    return not sub or rel == sub or rel.startswith(sub + '/')


def folder_status(path: Path) -> FolderStatus:
    """Each file's state under `path`, from the folder and its note alone: no Cirro calls."""
    root = find_root(path)
    note = read_note(root)
    scan = scan_folder(root, note.include_hidden)
    sub = _subpath(root, path)
    sizes = {**{p: e['size'] for p, e in note.freed.items()},
             **{p: e['size'] for p, e in note.files.items()},
             **{p: fp[0] for p, fp in scan.files.items()}}
    return FolderStatus(
        root=root,
        note=note,
        states={p: s for p, s in file_states(scan, note).items() if _under(p, sub)},
        sizes=sizes,
        problems={p: why for p, why in scan.problems.items() if _under(p, sub)},
        hidden_dirs=[d for d in scan.hidden_dirs if _under(d, sub)]
    )


def _read_sample_sheet(folder: Path) -> Optional[str]:
    path = folder / SAMPLE_SHEET_NAME
    return path.read_text() if path.is_file() else None


def choose_data_type(remote: CirroRemote, folder: Path, files: List[str], data_type: Optional[str], say: Say) -> str:
    """
    The data type for a new backup: the one named, checked against its file rules, or the one
    whose file rules these files meet, ignoring types that accept any file. Several matches need
    the user to choose; none means the generic type.
    """
    types = remote.data_types()
    if data_type:
        chosen = next((t for t in types if data_type in (t.id, t.name)), None)
        if chosen is None:
            raise BackupError(f"No data type named {data_type!r}")
        _, error = remote.check_file_rules(chosen.id, files, _read_sample_sheet(folder))
        if error:
            raise BackupError(f"These files don't fit {chosen.name}: {error}")
        return chosen.id

    say(f"Checking which of {len(types)} data types fit these files")
    matches = []
    for t in types:
        if t.id == GENERIC_DATA_TYPE:
            continue
        # Without the sample sheet: given one, Cirro checks the sheet instead of the file rules
        has_rules, error = remote.check_file_rules(t.id, files, None)
        if has_rules and not error and remote.check_file_rules(t.id, [MADE_UP_FILE_NAME], None)[1]:
            matches.append(t)
    if len(matches) > 1:
        names = ', '.join(f"{t.name} ({t.id})" for t in matches)
        raise BackupError(f"Several data types fit these files: {names}. Choose one with --data-type.")
    if matches:
        say(f"Data type: {matches[0].name}")
        return matches[0].id
    say("No data type's file rules match these files; using the generic data type")
    return GENERIC_DATA_TYPE


def create(remote: CirroRemote, folder: Path, project: str, name: Optional[str] = None,
           data_type: Optional[str] = None, description: str = '', include_hidden: bool = False,
           say: Say = print) -> str:
    """
    Upload every file in `folder` as a new dataset and write the folder's note.
    Run again after an interruption, it uploads the rest of the same files.
    Returns the dataset's ID.
    """
    folder = Path(folder).resolve()
    if not folder.is_dir():
        raise BackupError(f"{folder} isn't a folder")
    above = next((p for p in folder.parents if note_path(p).is_file()), None)
    if above:
        raise BackupError(f"{folder} is inside {above}, which is already backed up")

    with locked(folder):
        if note_path(folder).is_file():
            note = read_note(folder)
            if note.pending is None:
                raise BackupError(f"{folder} is already backed up to dataset {note.dataset['id']}")
            say(f"Resuming the upload into dataset {note.dataset['id']}")
        else:
            scan = scan_folder(folder, include_hidden)
            files = sorted(scan.files)
            if not files:
                raise BackupError(f"{folder} has no files to back up")
            if scan.problems:
                say(f"{len(scan.problems):,} items can't be backed up (see `cirro backup status --files`)")
            project_id, project_name = remote.find_project(project)
            process_id = choose_data_type(remote, folder, files, data_type, say)
            name = name or folder.name
            dataset_id = remote.create_dataset(project_id, process_id, name, description, files)
            say(f"Created dataset {name} ({dataset_id})")
            note = Note(project_id=project_id, project_name=project_name, process_id=process_id,
                        dataset={'id': dataset_id, 'name': name, 'uploaded_at': None, 'uploaded_by': None},
                        include_hidden=include_hidden, pending={'files': files, 'uploaded': {}})
            write_note(folder, note)
        _finish_upload(remote, folder, note, say)
        return note.dataset['id']


def _finish_upload(remote: CirroRemote, root: Path, note: Note, say: Say):
    """
    Upload the files not sent yet, check each one's checksum, then record the upload as done.

    Cirro ingests a dataset once every file listed at its creation has arrived, so the list
    can't change: a listed file that has gone stops the upload.
    """
    pending = note.pending
    dataset_id = note.dataset['id']
    scan = scan_folder(root, note.include_hidden)
    gone = [p for p in pending['files'] if p not in scan.files]
    if gone:
        raise BackupError(f"{len(gone):,} files listed when dataset {dataset_id} was created are no longer here, "
                          f"starting with {gone[0]}. Cirro waits for every listed file: put them back, then "
                          "run the command again.")

    # A file sent earlier is sent again if it changed since
    todo = [p for p in pending['files'] if pending['uploaded'].get(p) != scan.files[p]]
    total = len(pending['files'])
    if len(todo) < total:
        say(f"{total - len(todo):,} of {total:,} files were already uploaded")
    for start in range(0, len(todo), UPLOAD_BATCH_FILES):
        batch = todo[start:start + UPLOAD_BATCH_FILES]
        remote.upload(note.project_id, dataset_id, root, batch)
        for rel in batch:
            pending['uploaded'][rel] = scan.files[rel]
        write_note(root, note)
        say(f"Uploaded {total - len(todo) + start + len(batch):,} of {total:,} files")

    outcomes = Counter()
    for batch in _compare_batches(remote, root, note, pending['uploaded']):
        for rel, outcome in batch:
            fp = pending['uploaded'][rel]
            outcomes[outcome] += 1
            note.files[rel] = {'size': fp[0], 'fp': fp if outcome == 'match' else None}
    note.dataset.update(uploaded_at=datetime.now(timezone.utc).isoformat(timespec='seconds'),
                        uploaded_by=getpass.getuser())
    note.pending = None
    write_note(root, note)
    say(f"Uploaded {total:,} files; {describe(outcomes)}")


def describe(outcomes: Counter) -> str:
    labels = (('match', 'match Cirro by checksum'), ('differs', "don't match Cirro"),
              ('unavailable', 'have no checksum in Cirro'), ('changed', 'changed while being checked'))
    return ', '.join(f"{outcomes[key]:,} {label}" for key, label in labels if outcomes[key]) or 'nothing to check'


def verify(remote: CirroRemote, path: Path, say: Say = print) -> VerifyResult:
    """
    Compare the checksum of each file under `path` with its copy in Cirro, and record
    the result in the note.
    """
    root = find_root(path)
    with locked(root):
        raw = read_raw(root)
        converting = raw['version'] == APP_NOTE_VERSION
        note = from_app_note(raw) if converting else read_note(root)
        dataset_id = note.dataset['id']
        if note.pending:
            raise BackupError(f"The upload into dataset {dataset_id} didn't finish; "
                              f"run `cirro backup create {root}` to finish it first")
        if not remote.dataset_exists(note.project_id, dataset_id):
            raise BackupError(f"This folder's dataset, {note.dataset['name']} ({dataset_id}), "
                              "no longer exists in Cirro")
        if converting:
            # The app's note doesn't list the files backed up: take them from Cirro
            note.files = {rel: {'size': size, 'fp': None}
                          for rel, size in remote.list_files(note.project_id, dataset_id).items()}
            write_note(root, note)
            say("Converted this folder's note from the Cirro Uploader app")

        scan = scan_folder(root, note.include_hidden)
        sub = _subpath(root, path)
        result = VerifyResult(root=root)
        backed_up = [p for p in note.files if _under(p, sub)]
        result.missing = sorted(p for p in backed_up if p not in scan.files and p not in note.freed)
        here = {p: scan.files[p] for p in backed_up if p in scan.files}
        say(f"Checking {len(here):,} files against Cirro")
        for batch in _compare_batches(remote, root, note, here):
            for rel, outcome in batch:
                result.outcomes[outcome] += 1
                if outcome == 'differs':
                    result.differs.append(rel)
                if outcome != 'changed':  # changed while being read: leave it for the next check
                    note.files[rel]['fp'] = here[rel] if outcome == 'match' else None
            write_note(root, note)
        result.new = sum(1 for p in scan.files if p not in note.files and _under(p, sub))
        return result
