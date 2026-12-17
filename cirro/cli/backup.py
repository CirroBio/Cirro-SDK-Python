import os
from collections import Counter
from pathlib import Path

import click

from cirro.config import Constants
from cirro.file_utils import bytes_to_human_readable

STATES = ('synced', 'changed', 'new', 'freed', 'missing')
# How a check of a file against Cirro is reported; see cirro.backup.engine.CheckResult
OUTCOMES = {
    'match': 'match Cirro by checksum',
    'differs': 'differ from Cirro',
    'absent': "can't be found in Cirro",
    'unavailable': 'have no checksum in Cirro',
    'changed': 'changed while being uploaded or checked'
}
LISTED_OUTCOMES = ('differs', 'absent', 'changed')

path_argument = click.argument('path', default='.', type=click.Path(exists=True, file_okay=False, path_type=Path))
threads_option = click.option('--threads', default=Constants.default_transfer_threads, show_default=True, type=int,
                              help='Number of files to transfer at once (1 disables threading)')


def _engine():
    if os.name == 'nt':
        raise click.ClickException('cirro backup works on Linux and macOS only')
    from cirro.backup import engine
    return engine


def _remote(threads: int = Constants.default_transfer_threads):
    from cirro.backup.remote import CirroRemote
    from cirro.cli.controller import _init_cirro_client
    return CirroRemote(_init_cirro_client(), threads=threads)


def _run(command, *args, **kwargs):
    from cirro.backup.note import BackupError
    from cirro.backup.remote import REMOTE_ERRORS
    try:
        return command(*args, **kwargs)
    except (BackupError, *REMOTE_ERRORS) as err:
        raise click.ClickException(str(err))


def _report(result):
    counts = Counter(result.outcomes.values())
    summary = [f"{counts[outcome]:,} {label}" for outcome, label in OUTCOMES.items() if counts[outcome]]
    click.echo(', '.join(summary) or 'No files to check')
    lists = [(label, result.paths(outcome)) for outcome, label in OUTCOMES.items() if outcome in LISTED_OUTCOMES]
    for label, paths in (*lists, ('are missing here', result.missing)):
        if paths:
            click.echo(f"{len(paths):,} files {label}:")
            for file_path in paths:
                click.echo(f"  {file_path}")
    if result.new:
        click.echo(f"{result.new:,} new files aren't in the backup")


@click.group(help='Back up a folder to Cirro and check that it still matches')
def backup():
    pass


@backup.command(help='Show which files match the backup, changed, are new, were freed or are missing. '
                     'Reads only the folder and its note, so it needs no sign-in.')
@path_argument
@click.option('--files', 'list_files', is_flag=True, help='List each file with its state')
@click.option('--state', 'only_states', help='Only list files in these states, e.g. changed,new')
def status(path, list_files, only_states):
    result = _run(_engine().folder_status, path)
    note = result.note
    click.echo(f"{result.root}")
    click.echo(f"Backed up to project {note.project_name}: dataset {note.dataset['name']} ({note.dataset['id']})")
    if note.pending:
        click.echo(f"The upload hasn't finished: run `cirro backup create {result.root}`")

    counts = Counter(result.states.values())
    for state in STATES:
        if counts[state]:
            size = sum(result.sizes[p] for p, s in result.states.items() if s == state)
            click.echo(f"  {state:<8} {counts[state]:>9,} files  {bytes_to_human_readable(size):>10}")
    if result.hidden_dirs:
        click.echo(f"Hidden folders left out: {', '.join(result.hidden_dirs)}")
    if result.problems:
        click.echo(f"Can't be backed up: {len(result.problems):,} items")

    if list_files or only_states:
        wanted = set(only_states.split(',')) if only_states else set(STATES)
        unknown = wanted - set(STATES)
        if unknown:
            raise click.BadParameter(f"unknown state {', '.join(sorted(unknown))}", param_hint='--state')
        for file_path, state in sorted(result.states.items()):
            if state in wanted:
                click.echo(f"{state}\t{file_path}")
        if not only_states:
            for file_path, why in sorted(result.problems.items()):
                click.echo(f"blocked\t{file_path}\t{why}")


@backup.command(help='Upload a folder as a new dataset and write a note at its root saying where it went. '
                     'Run it again with just the folder to continue an upload that was interrupted.')
@path_argument
@click.option('--project', help='Name or ID of the project (required for a new backup)')
@click.option('--name', help='Name of the dataset (default: the folder name)')
@click.option('--data-type', help='Name or ID of the data type (default: the one whose file rules '
                                  'these files meet, or the generic type)')
@click.option('--description', default='', help='Description of the dataset')
@click.option('--include-hidden', is_flag=True, help='Include hidden folders (names starting with .)')
@threads_option
def create(path, project, name, data_type, description, include_hidden, threads):
    engine = _engine()
    result = _run(engine.create, _run(_remote, threads), path, project=project, name=name, data_type=data_type,
                  description=description, include_hidden=include_hidden, say=click.echo)
    click.echo(f"Backed up to dataset {result.dataset_id}")
    _report(result)


@backup.command(help="Compare each file's checksum with its copy in Cirro")
@path_argument
def verify(path):
    engine = _engine()
    _report(_run(engine.verify, _run(_remote), path, say=click.echo))


@backup.command(help='Delete local files whose checksum matches their copy in Cirro, one at a time. '
                     'PATHS are files or folders inside one backed-up folder (default: the current folder).')
@click.argument('paths', nargs=-1, type=click.Path(exists=True, path_type=Path))
@click.option('--dry-run', is_flag=True, help='List the files that would be deleted, and stop')
@click.option('--yes', is_flag=True, help="Don't ask for confirmation")
def free(paths, dry_run, yes):
    _engine()
    from cirro.backup import free as freeing
    remote = _run(_remote)
    plan = _run(freeing.plan_free, remote, list(paths) or [Path('.')])
    if not plan.files:
        click.echo('No files here match Cirro yet: run `cirro backup verify` to check them')
        return
    for file_path in sorted(plan.files):
        click.echo(f"  {file_path}")
    click.echo(f"{len(plan.files):,} files, {bytes_to_human_readable(plan.size)}, are in dataset "
               f"{plan.dataset['name']} ({plan.dataset['id']}), created by {plan.created_by}")
    if dry_run:
        return
    click.echo(f"After this, Cirro holds the only copy of these files. Only {plan.created_by} or a project admin "
               f"can delete the dataset there, and Cirro keeps a deleted dataset's files for "
               f"{plan.retention_days} days before erasing them.")
    if not yes:
        click.confirm('Delete these files here?', abort=True)
    result = _run(freeing.free, remote, plan, say=click.echo)
    click.echo(f"Freed {bytes_to_human_readable(result.freed_bytes)} ({len(result.freed):,} files)")
    _list_by_reason('kept', result.kept, freeing.KEPT_REASONS)


@backup.command(help='Download freed files back into place. PATHS are files or folders inside one backed-up '
                     'folder (default: the current folder). Missing files come back only when named one by one, '
                     'or with --include-missing.')
@click.argument('paths', nargs=-1, type=click.Path(path_type=Path))
@click.option('--include-missing', is_flag=True, help='Also restore files deleted here without `free`')
@click.option('--to', 'to', type=click.Path(file_okay=False, path_type=Path),
              help='Put the files under this folder instead, with the same relative paths')
@click.option('--dataset', 'dataset_id', help='Restore every file of this dataset under --to, without a backed-up '
                                              'folder (for one that no longer exists)')
@threads_option
def restore(paths, include_missing, to, dataset_id, threads):
    _engine()
    from cirro.backup import restore as restoring
    remote = _run(_remote, threads)
    if dataset_id:
        if not to or paths or include_missing:
            raise click.UsageError('--dataset takes --to, and no PATHS or --include-missing')
        result = _run(restoring.restore_dataset, remote, dataset_id, to, say=click.echo)
    else:
        result = _run(restoring.restore, remote, list(paths) or [Path('.')], include_missing=include_missing,
                      to=to, say=click.echo)
    click.echo(f"Restored {bytes_to_human_readable(result.restored_bytes)} ({len(result.restored):,} files)")
    _list_by_reason('not restored', result.not_restored, restoring.NOT_RESTORED_REASONS)


def _list_by_reason(label, paths_by_reason, reasons):
    for reason, text in reasons.items():
        paths = sorted(p for p, why in paths_by_reason.items() if why == reason)
        if paths:
            click.echo(f"{len(paths):,} files {label}, because {text}:")
            for file_path in paths:
                click.echo(f"  {file_path}")
