"""
Walk a backed-up folder and fingerprint each file.

A file's fingerprint is [size, mtime_ns, ctime_ns, inode]. Users can set mtime freely
(touch -r, rsync -t) but not ctime, and a copied or replaced file gets a new inode, so a
copied folder or a swapped file never matches a checksum check made on the original.
"""
import os
import stat
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List

NOTE_NAME = '.cirro-backup.json'
LOCK_NAME = '.cirro-backup.lock'
# Our own files, their temporary copies, and macOS clutter are never backed up
IGNORED_NAMES = {NOTE_NAME, LOCK_NAME, '.DS_Store'}
IGNORED_PREFIXES = ('.cirro-backup.', '._')


def is_ignored(name: str) -> bool:
    return name in IGNORED_NAMES or name.startswith(IGNORED_PREFIXES)


def fingerprint(st: os.stat_result) -> List[int]:
    return [st.st_size, st.st_mtime_ns, st.st_ctime_ns, st.st_ino]


@dataclass
class Scan:
    files: Dict[str, List[int]] = field(default_factory=dict)  # relative path -> fingerprint
    hidden_dirs: List[str] = field(default_factory=list)  # hidden folders left out of the backup
    problems: Dict[str, str] = field(default_factory=dict)  # relative path -> why it can't be backed up
    nested_backups: List[str] = field(default_factory=list)  # folders inside that have their own backup


def scan_folder(folder: Path, include_hidden: bool = False) -> Scan:
    """
    Every regular file under `folder`, by relative POSIX path.

    Dot-files are included. Hidden folders are left out unless `include_hidden`.
    Symlinks to files are followed (the content is what is backed up); linked folders are not.
    """
    out = Scan()

    def on_error(err: OSError):
        out.problems[Path(err.filename).relative_to(folder).as_posix()] = 'unreadable folder'

    for dirpath, dirnames, filenames in os.walk(folder, onerror=on_error, followlinks=False):
        here = Path(dirpath)
        rel_dir = here.relative_to(folder)
        if rel_dir.parts and NOTE_NAME in filenames:
            out.nested_backups.append(rel_dir.as_posix())
        for name in list(dirnames):
            rel = (rel_dir / name).as_posix()
            if is_ignored(name):
                dirnames.remove(name)
            elif (here / name).is_symlink():
                dirnames.remove(name)
                out.problems[rel] = 'linked folder'
            elif name.startswith('.') and not include_hidden:
                dirnames.remove(name)
                out.hidden_dirs.append(rel)
        for name in filenames:
            if is_ignored(name):
                continue
            rel = (rel_dir / name).as_posix()
            path = here / name
            try:
                st = path.stat()
            except FileNotFoundError:
                out.problems[rel] = 'broken link'
                continue
            except OSError:
                out.problems[rel] = 'unreadable'
                continue
            if not stat.S_ISREG(st.st_mode):
                out.problems[rel] = 'not a regular file'
            elif not os.access(path, os.R_OK):
                out.problems[rel] = 'unreadable'
            else:
                out.files[rel] = fingerprint(st)
    out.hidden_dirs.sort()
    return out
