"""
Back up a folder to Cirro as one dataset and keep track of it: create, verify and status.
"""
import getpass
import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Dict, Iterator, List, Optional, Tuple

from cirro_api_client.v1.models import Process, Status

from cirro.backup.note import BackupError, Note, find_root, locked, note_path, read_note, write_note
from cirro.backup.remote import GENERIC_DATA_TYPE, REMOTE_ERRORS, CirroRemote, NotInCirro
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
class CheckResult:
    root: Path
    dataset_id: str
    # path -> match, differs, unavailable, absent or changed (see `compare` and `_check`)
    outcomes: Dict[str, str] = field(default_factory=dict)
    missing: List[str] = field(default_factory=list)  # backed up, but no longer in the folder
    new: int = 0

    def paths(self, outcome: str) -> List[str]:
        return sorted(p for p, found in self.outcomes.items() if found == outcome)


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


def _check(remote: CirroRemote, root: Path, note: Note, fps: Dict[str, List[int]],
           result: CheckResult) -> Iterator[int]:
    """
    Compare each of these files with its copy in Cirro, `remote.threads` at a time, and record
    the outcomes in `note` and `result`: those of `compare`, or "absent" if Cirro has no such file.
    Yields how many are done after each batch, so stopping early only waits for one batch.
    """
    def check(rel: str) -> Tuple[str, str]:
        try:
            checksum = remote.checksum(note.project_id, note.dataset['id'], rel)
        except NotInCirro:
            return rel, 'absent'
        return rel, compare(root / rel, fps[rel], checksum)

    paths = sorted(fps)
    with ThreadPoolExecutor(max_workers=remote.threads) as executor:
        for start in range(0, len(paths), CHECK_BATCH_FILES):
            for rel, outcome in executor.map(check, paths[start:start + CHECK_BATCH_FILES]):
                result.outcomes[rel] = outcome
                note.files[rel]['fp'] = fps[rel] if outcome == 'match' else None
            yield len(result.outcomes)


def file_states(scan: Scan, note: Note) -> Dict[str, str]:
    """Each file's state. A backed-up file that is here but can't be read is in `scan.problems` instead."""
    states = {}
    for rel, fp in scan.files.items():
        entry = note.files.get(rel)
        states[rel] = 'new' if entry is None else 'synced' if entry['fp'] == fp else 'changed'
    for rel in note.freed:
        states.setdefault(rel, 'freed')
    for rel in note.files:
        if rel not in scan.problems:
            states.setdefault(rel, 'missing')
    return states


def _subpath(root: Path, path: Path) -> str:
    try:
        sub = Path(path).resolve().relative_to(root).as_posix()
    except ValueError:
        raise BackupError(f"{path} isn't inside {root}")
    return '' if sub == '.' else sub


def _under(rel: str, sub: str) -> bool:
    return not sub or rel == sub or rel.startswith(sub + '/')


def subpaths(root: Path, paths: List[Path]) -> List[str]:
    """Each of `paths` relative to the backed-up folder `root`; "" for the folder itself"""
    return [_subpath(root, path) for path in paths]


def selected(rel: str, subs: List[str]) -> bool:
    """Whether the file `rel` is one of `subs` or inside one"""
    return any(_under(rel, sub) for sub in subs)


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


def _named_data_type(types: List[Process], name_or_id: str) -> Process:
    for data_type in types:
        if name_or_id in (data_type.id, data_type.name):
            return data_type
    raise BackupError(f"No data type named {name_or_id!r}")


def choose_data_type(remote: CirroRemote, folder: Path, files: List[str], data_type: Optional[str], say: Say) -> str:
    """
    The data type for a new backup: the one named, checked against its file rules, or the one
    whose file rules these files meet, ignoring types that accept any file. Several matches need
    the user to choose; none means the generic type.
    """
    types = remote.data_types()
    if data_type:
        chosen = _named_data_type(types, data_type)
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


def create(remote: CirroRemote, folder: Path, project: Optional[str] = None, name: Optional[str] = None,
           data_type: Optional[str] = None, description: str = '', include_hidden: bool = False,
           say: Say = print) -> CheckResult:
    """
    Upload every file in `folder` as a new dataset, check each one's checksum and write the
    folder's note. Run again after an interruption, it uploads the rest of the same files;
    the settings were fixed when the dataset was created, so none are needed then.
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
            _refuse_other_settings(remote, note, project, name, data_type, include_hidden)
            say(f"Resuming the upload into dataset {note.dataset['name']} ({note.dataset['id']}) "
                f"in project {note.project_name}")
        else:
            if not project:
                raise BackupError("A new backup needs a project: name one with --project")
            note = _start(remote, folder, project, name or folder.name, data_type, description, include_hidden, say)
        try:
            return _finish_upload(remote, folder, note, say)
        except REMOTE_ERRORS as err:
            raise BackupError(f"The upload into dataset {note.dataset['id']} didn't finish: {err}\n"
                              f"Run `cirro backup create {folder}` to continue it.") from err


def _start(remote: CirroRemote, folder: Path, project: str, name: str, data_type: Optional[str],
           description: str, include_hidden: bool, say: Say) -> Note:
    """Create the dataset for a new backup and write the note that lets its upload resume."""
    scan = scan_folder(folder, include_hidden)
    if scan.nested_backups:
        raise BackupError(f"{folder / scan.nested_backups[0]} inside {folder} is already backed up on its own")
    files = sorted(scan.files)
    if not files:
        raise BackupError(f"{folder} has no files to back up")
    if scan.problems:
        say(f"{len(scan.problems):,} items can't be backed up (see `cirro backup status --files`)")
    project_id, project_name = remote.find_project(project)
    process_id = choose_data_type(remote, folder, files, data_type, say)
    dataset_id = remote.create_dataset(project_id, process_id, name, description, files)
    say(f"Created dataset {name} ({dataset_id})")
    note = Note(project_id=project_id, project_name=project_name, process_id=process_id,
                dataset={'id': dataset_id, 'name': name, 'uploaded_at': None, 'uploaded_by': None},
                include_hidden=include_hidden,
                pending={'files': {p: scan.files[p][0] for p in files}, 'uploaded': {}})
    write_note(folder, note)
    return note


def _refuse_other_settings(remote: CirroRemote, note: Note, project: Optional[str], name: Optional[str],
                           data_type: Optional[str], include_hidden: bool):
    """A resumed upload keeps the settings its dataset was created with: refuse different ones."""
    different = []
    if project and project not in (note.project_id, note.project_name):
        different.append('--project')
    if name and name != note.dataset['name']:
        different.append('--name')
    if data_type and _named_data_type(remote.data_types(), data_type).id != note.process_id:
        different.append('--data-type')
    if include_hidden and not note.include_hidden:
        different.append('--include-hidden')
    if different:
        raise BackupError(f"An upload of this folder into dataset {note.dataset['name']} ({note.dataset['id']}) in "
                          f"project {note.project_name} hasn't finished, and it was started with a different "
                          f"{', '.join(different)}. Leave that out to continue the upload.")


def _finish_upload(remote: CirroRemote, root: Path, note: Note, say: Say) -> CheckResult:
    """Upload the files not sent yet, check each one's checksum, then record the upload as done."""
    files = note.pending['files']
    dataset_id = note.dataset['id']
    scan = scan_folder(root, note.include_hidden)
    here = {p: scan.files[p] for p in files if p in scan.files}
    status = remote.dataset_status(note.project_id, dataset_id)
    if status is None:
        raise BackupError(f"Dataset {note.dataset['name']} ({dataset_id}) was deleted in Cirro before its upload "
                          f"finished. To start again with a new dataset, delete {note_path(root)} first.")
    # Cirro stops taking files once every listed one has arrived, so past PENDING there is
    # nothing left to send: files edited since then show up as different in the check below
    if status == Status.PENDING:
        _upload_rest(remote, root, note, here, say)

    note.files = {p: {'size': here[p][0] if p in here else size, 'fp': None} for p, size in files.items()}
    result = CheckResult(root=root, dataset_id=dataset_id, missing=sorted(files.keys() - here.keys()))
    for done in _check(remote, root, note, here, result):
        say(f"Checked {done:,} of {len(here):,} files")
    note.dataset.update(uploaded_at=datetime.now(timezone.utc).isoformat(timespec='seconds'),
                        uploaded_by=local_user())
    note.pending = None
    write_note(root, note)
    return result


def _upload_rest(remote: CirroRemote, root: Path, note: Note, here: Dict[str, List[int]], say: Say):
    """
    Upload the files not sent yet, and any that changed since they were sent.

    Cirro ingests a dataset once every file listed at its creation has arrived, so the list
    can't change: a listed file that has gone stops the upload.
    """
    files, uploaded = note.pending['files'], note.pending['uploaded']
    gone = [p for p in files if p not in here]
    if gone:
        raise BackupError(f"{len(gone):,} files listed when dataset {note.dataset['id']} was created are no longer "
                          f"here, starting with {gone[0]}. Cirro waits for every listed file: put them back, then "
                          "run the command again.")

    todo = [p for p in files if uploaded.get(p) != here[p]]
    total = len(files)
    if len(todo) < total:
        say(f"{total - len(todo):,} of {total:,} files were already uploaded")
    for start in range(0, len(todo), UPLOAD_BATCH_FILES):
        batch = todo[start:start + UPLOAD_BATCH_FILES]
        remote.upload(note.project_id, note.dataset['id'], root, batch)
        for rel in batch:
            uploaded[rel] = here[rel]
        write_note(root, note)
        say(f"Uploaded {total - len(todo) + start + len(batch):,} of {total:,} files")


def local_user() -> str:
    try:
        return getpass.getuser()
    except (KeyError, OSError):  # a container's user may have no name
        return str(os.getuid())


def verify(remote: CirroRemote, path: Path, say: Say = print) -> CheckResult:
    """
    Compare the checksum of each file under `path` with its copy in Cirro, and record
    the result in the note.
    """
    root = find_root(path)
    with locked(root):
        note = read_note(root)
        dataset_id = note.dataset['id']
        if note.pending:
            raise BackupError(f"The upload into dataset {dataset_id} didn't finish; "
                              f"run `cirro backup create {root}` to finish it first")
        if remote.dataset_status(note.project_id, dataset_id) is None:
            raise BackupError(f"This folder's dataset, {note.dataset['name']} ({dataset_id}), was deleted in Cirro")

        scan = scan_folder(root, note.include_hidden)
        sub = _subpath(root, path)
        backed_up = [p for p in note.files if _under(p, sub)]
        here = {p: scan.files[p] for p in backed_up if p in scan.files}
        result = CheckResult(
            root=root,
            dataset_id=dataset_id,
            missing=sorted(p for p in backed_up
                           if p not in scan.files and p not in note.freed and p not in scan.problems),
            new=sum(1 for p in scan.files if p not in note.files and _under(p, sub))
        )
        say(f"Checking {len(here):,} files against Cirro")
        for _ in _check(remote, root, note, here, result):
            write_note(root, note)
        return result
