import errno
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from botocore.exceptions import ClientError
from cirro_api_client.v1.models import Status
from click.testing import CliRunner

from cirro.backup import engine
from cirro.backup.note import BackupError, NOTE_VERSION, locked, read_note, write_note
from cirro.backup.remote import GENERIC_DATA_TYPE, CirroRemote, NotInCirro
from cirro.backup.scan import LOCK_NAME, NOTE_NAME, scan_folder
from cirro.cli.cli import run
from cirro.file_utils import get_checksum
from cirro.services.dataset import DatasetService
from cirro.services.file import FileService

PROJECT = ('proj-1', 'Genomics')
FASTQ_TYPE = 'paired_dnaseq'
TEXT_TYPE = 'text_files'


def _fastq_rule(files):
    error = None if any(f.endswith('.fastq.gz') for f in files) else 'needs .fastq.gz files'
    return True, error


def _text_rule(files):
    error = None if all(f.endswith('.txt') for f in files) else 'only .txt files'
    return True, error


class FakeRemote:
    """
    Cirro on local disk. Uploads are copied and checksummed with the SDK's CRC64NVME code,
    as S3 does. Like Cirro, it takes files only until every expected one has
    arrived, and keeps a deleted dataset's record. Has the same methods as cirro.backup.remote.CirroRemote.
    """
    def __init__(self, store: Path):
        self.store = store
        self.threads = 4
        self.datasets = {}
        self.uploads = []
        self.fail_upload_after = None
        self.rules = {FASTQ_TYPE: _fastq_rule, TEXT_TYPE: _text_rule, 'images': lambda files: (True, None),
                      'no_rules': lambda files: (False, None)}

    def find_project(self, name_or_id):
        if name_or_id in PROJECT:
            return PROJECT
        raise BackupError(f"No project named {name_or_id!r}")

    def data_types(self):
        return [SimpleNamespace(id=GENERIC_DATA_TYPE, name='Files'),
                SimpleNamespace(id=FASTQ_TYPE, name='Paired DNAseq'),
                SimpleNamespace(id=TEXT_TYPE, name='Text files'),
                SimpleNamespace(id='images', name='Images'),  # its rules accept any file, as in Cirro
                SimpleNamespace(id='no_rules', name='Anything')]

    def check_file_rules(self, process_id, files, sample_sheet):
        if sample_sheet:  # as Cirro does, check the sheet in place of the file rules
            return True, None
        return self.rules.get(process_id, lambda f: (False, None))(files)

    def create_dataset(self, project_id, process_id, name, description, files):
        dataset_id = f'ds-{len(self.datasets)}'
        self.datasets[dataset_id] = {'project': project_id, 'process': process_id, 'name': name,
                                     'description': description, 'expected': list(files), 'checksums': {},
                                     'status': Status.PENDING}
        return dataset_id

    def upload(self, project_id, dataset_id, folder, files):
        if self.fail_upload_after is not None and len(self.uploads) >= self.fail_upload_after:
            raise ConnectionError('network went away')
        dataset = self.datasets[dataset_id]
        if dataset['status'] != Status.PENDING:
            raise RuntimeError("Cannot upload files to a dataset that's already been created")
        self.uploads.append((dataset_id, list(files)))
        for rel in files:
            dst = self.store / dataset_id / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(Path(folder, rel), dst)
            dataset['checksums'][rel] = get_checksum(dst, 'CRC64NVME')
        if set(dataset['expected']) <= set(dataset['checksums']):
            dataset['status'] = Status.COMPLETED

    def delete(self, dataset_id):
        self.datasets[dataset_id].update(status=Status.DELETED, checksums={})

    def dataset_status(self, project_id, dataset_id):
        status = self.datasets[dataset_id]['status']
        return None if status == Status.DELETED else status

    def checksum(self, project_id, dataset_id, path):
        if path not in self.datasets[dataset_id]['checksums']:
            raise NotInCirro(path)
        value = self.datasets[dataset_id]['checksums'][path]
        return ('CRC64NVME', value) if value else None


class BackupTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        tmp = Path(self._tmp.name)
        self.folder = tmp / 'run1'
        self.folder.mkdir()
        self.remote = FakeRemote(tmp / 'cirro')
        self.messages = []

    def tearDown(self):
        self._tmp.cleanup()

    def say(self, message):
        self.messages.append(message)

    def write(self, rel, text):
        path = self.folder / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        return path

    def create(self, **kwargs):
        return engine.create(self.remote, self.folder, project='Genomics', say=self.say, **kwargs)

    def states(self, path=None):
        return engine.folder_status(path or self.folder).states


class TestScan(BackupTestCase):
    def test_dot_files_in_hidden_folders_and_links(self):
        self.write('a.txt', 'a')
        self.write('.env', 'dot-file')
        self.write('.snakemake/log.txt', 'log')
        self.write('sub/b.txt', 'b')
        (self.folder / 'linked').symlink_to(self.folder / 'sub')
        (self.folder / 'dangling').symlink_to(self.folder / 'nowhere')
        (self.folder / NOTE_NAME).write_text('{}')
        (self.folder / LOCK_NAME).write_text('')

        scan = scan_folder(self.folder)
        self.assertEqual(sorted(scan.files), ['.env', 'a.txt', 'sub/b.txt'])
        self.assertEqual(scan.hidden_dirs, ['.snakemake'])
        self.assertEqual(scan.problems, {'linked': 'linked folder', 'dangling': 'broken link'})

        self.assertIn('.snakemake/log.txt', scan_folder(self.folder, include_hidden=True).files)


class TestCreate(BackupTestCase):
    def test_uploads_every_file_and_writes_the_note(self):
        self.write('a.txt', 'alpha')
        self.write('sub/b.txt', 'beta')

        dataset_id = self.create(data_type=TEXT_TYPE).dataset_id

        dataset = self.remote.datasets[dataset_id]
        self.assertEqual(dataset['expected'], ['a.txt', 'sub/b.txt'])
        self.assertEqual(dataset['name'], 'run1')
        note = read_note(self.folder)
        self.assertEqual(note.project_name, 'Genomics')
        self.assertEqual(note.dataset['id'], dataset_id)
        self.assertIsNotNone(note.dataset['uploaded_at'])
        self.assertIsNone(note.pending)
        self.assertEqual(self.states(), {'a.txt': 'synced', 'sub/b.txt': 'synced'})
        mode = stat.S_IMODE((self.folder / NOTE_NAME).stat().st_mode)
        self.assertEqual(mode, 0o644)

    def test_refuses_a_folder_already_backed_up_or_inside_one(self):
        self.write('sub/a.txt', 'a')
        self.create()
        with self.assertRaisesRegex(BackupError, 'already backed up'):
            self.create()
        with self.assertRaisesRegex(BackupError, 'is inside'):
            engine.create(self.remote, self.folder / 'sub', project='Genomics', say=self.say)

    def test_data_type_from_file_rules(self):
        self.write('reads_R1.fastq.gz', 'reads')
        self.create()
        self.assertEqual(self.remote.datasets['ds-0']['process'], FASTQ_TYPE)

    def test_no_matching_rules_uses_the_generic_type(self):
        self.write('image.tif', 'pixels')
        self.create()
        self.assertEqual(self.remote.datasets['ds-0']['process'], GENERIC_DATA_TYPE)

    def test_a_sample_sheet_does_not_make_every_type_match(self):
        self.write('reads_R1.fastq.gz', 'reads')
        self.write('samplesheet.csv', 'sample,fastq_1\ns1,reads_R1.fastq.gz\n')
        self.create()
        self.assertEqual(self.remote.datasets['ds-0']['process'], FASTQ_TYPE)

    def test_several_matching_types_must_be_chosen(self):
        self.write('notes.txt', 'text')
        self.remote.rules['notes_type'] = _text_rule
        with patch.object(self.remote, 'data_types', return_value=[
            *self.remote.data_types(), SimpleNamespace(id='notes_type', name='Notes')
        ]):
            with self.assertRaisesRegex(BackupError, 'Several data types'):
                self.create()
        self.assertEqual(self.remote.datasets, {})

    def test_named_type_must_fit_its_rules(self):
        self.write('image.tif', 'pixels')
        with self.assertRaisesRegex(BackupError, "don't fit Paired DNAseq"):
            self.create(data_type='Paired DNAseq')

    def test_resumes_the_same_files_after_an_interruption(self):
        for i in range(3):
            self.write(f'f{i}.txt', str(i))
        self.remote.fail_upload_after = 1
        with patch.object(engine, 'UPLOAD_BATCH_FILES', 1):
            with self.assertRaisesRegex(BackupError, 'network went away\nRun `cirro backup create'):
                self.create()
            self.write('late.txt', 'added after the dataset was created')
            self.remote.fail_upload_after = None
            dataset_id = self.create().dataset_id

        self.assertEqual(dataset_id, 'ds-0')
        self.assertEqual([files for _, files in self.remote.uploads], [['f0.txt'], ['f1.txt'], ['f2.txt']])
        self.assertEqual(self.states()['late.txt'], 'new')

    def test_resume_stops_when_a_listed_file_is_gone(self):
        self.write('a.txt', 'a')
        self.write('b.txt', 'b')
        self.remote.fail_upload_after = 0
        with self.assertRaisesRegex(BackupError, 'network went away\nRun `cirro backup create'):
            self.create()
        (self.folder / 'b.txt').unlink()
        self.remote.fail_upload_after = None
        with self.assertRaisesRegex(BackupError, 'starting with b.txt'):
            self.create()

    def interrupt_after_upload(self):
        """Stop `create` once Cirro has every file but before any is checked"""
        with patch.object(engine, '_check', side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.create()

    def test_resumes_after_cirro_stopped_taking_files(self):
        self.write('edited.txt', 'first')
        self.write('gone.txt', 'deleted')
        self.write('touched.txt', 'same')
        self.interrupt_after_upload()
        self.write('edited.txt', 'second version')
        (self.folder / 'gone.txt').unlink()
        os.utime(self.folder / 'touched.txt', ns=(1, 1))

        result = self.create()

        self.assertEqual(len(self.remote.uploads), 1)
        self.assertEqual(result.outcomes, {'edited.txt': 'differs', 'touched.txt': 'match'})
        self.assertEqual(result.missing, ['gone.txt'])
        self.assertEqual(self.states(), {'edited.txt': 'changed', 'gone.txt': 'missing', 'touched.txt': 'synced'})

    def test_resuming_into_a_deleted_dataset_says_how_to_start_again(self):
        self.write('a.txt', 'a')
        self.interrupt_after_upload()
        self.remote.delete('ds-0')
        with self.assertRaisesRegex(BackupError, 'was deleted in Cirro .* delete .*' + NOTE_NAME):
            self.create()
        (self.folder / NOTE_NAME).unlink()
        self.assertEqual(self.create().dataset_id, 'ds-1')

    def test_resuming_takes_the_same_settings_or_none(self):
        self.write('a.txt', 'a')
        self.interrupt_after_upload()
        for setting, option in (({'project': 'Other'}, '--project'), ({'name': 'other'}, '--name'),
                                ({'data_type': GENERIC_DATA_TYPE}, '--data-type'),
                                ({'include_hidden': True}, '--include-hidden')):
            with self.subTest(option), self.assertRaisesRegex(BackupError, f'different {option}'):
                engine.create(self.remote, self.folder, say=self.say, **setting)
        result = engine.create(self.remote, self.folder, project=PROJECT[0], name='run1', data_type='Text files',
                               say=self.say)
        self.assertEqual(result.outcomes, {'a.txt': 'match'})

    def test_a_file_edited_during_the_upload_is_reported(self):
        self.write('a.txt', 'first')
        upload = self.remote.upload

        def upload_then_edit(*args):
            upload(*args)
            self.write('a.txt', 'second version')

        with patch.object(self.remote, 'upload', upload_then_edit):
            result = self.create()
        self.assertEqual(result.paths('changed'), ['a.txt'])
        self.assertEqual(self.states(), {'a.txt': 'changed'})

    def test_a_user_without_a_name_can_finish(self):
        self.write('a.txt', 'a')
        with patch('getpass.getuser', side_effect=KeyError('uid not found')):
            self.create()
        self.assertEqual(read_note(self.folder).dataset['uploaded_by'], str(os.getuid()))


class TestStatus(BackupTestCase):
    def setUp(self):
        super().setUp()
        self.write('keep.txt', 'unchanged')
        self.write('edit.txt', 'first version')
        self.write('gone.txt', 'deleted later')
        self.create()

    def test_states_and_subfolders(self):
        self.write('edit.txt', 'second version, longer')
        self.write('sub/new.txt', 'x')
        (self.folder / 'gone.txt').unlink()
        self.assertEqual(self.states(), {'keep.txt': 'synced', 'edit.txt': 'changed', 'gone.txt': 'missing',
                                         'sub/new.txt': 'new'})
        self.assertEqual(self.states(self.folder / 'sub'), {'sub/new.txt': 'new'})

    def test_a_touched_file_shows_as_changed_until_verified(self):
        os.utime(self.folder / 'keep.txt', ns=(1, 1))
        self.assertEqual(self.states()['keep.txt'], 'changed')
        engine.verify(self.remote, self.folder, say=self.say)
        self.assertEqual(self.states()['keep.txt'], 'synced')


class TestVerify(BackupTestCase):
    def setUp(self):
        super().setUp()
        self.write('a.txt', 'alpha')
        self.write('b.txt', 'beta')
        self.first = self.create().dataset_id

    def test_reports_differences_and_missing_files(self):
        self.remote.datasets[self.first]['checksums']['a.txt'] = 'AAAAAAAAAAA='
        (self.folder / 'b.txt').unlink()

        result = engine.verify(self.remote, self.folder, say=self.say)

        self.assertEqual(result.paths('differs'), ['a.txt'])
        self.assertEqual(result.missing, ['b.txt'])
        self.assertEqual(self.states()['a.txt'], 'changed')

    def test_every_file_is_checked_across_batches(self):
        self.remote.datasets[self.first]['checksums']['b.txt'] = 'AAAAAAAAAAA='
        with patch.object(engine, 'CHECK_BATCH_FILES', 1):
            result = engine.verify(self.remote, self.folder, say=self.say)
        self.assertEqual(result.outcomes, {'a.txt': 'match', 'b.txt': 'differs'})
        self.assertEqual(self.states(), {'a.txt': 'synced', 'b.txt': 'changed'})

    def test_stops_when_the_dataset_was_deleted_in_cirro(self):
        self.remote.delete(self.first)
        with self.assertRaisesRegex(BackupError, 'was deleted in Cirro'):
            engine.verify(self.remote, self.folder, say=self.say)

    def test_a_file_gone_from_cirro_is_not_synced(self):
        del self.remote.datasets[self.first]['checksums']['a.txt']
        result = engine.verify(self.remote, self.folder, say=self.say)
        self.assertEqual(result.outcomes, {'a.txt': 'absent', 'b.txt': 'match'})
        self.assertEqual(self.states(), {'a.txt': 'changed', 'b.txt': 'synced'})

    def test_unfinished_upload_must_be_finished_first(self):
        note = read_note(self.folder)
        note.pending = {'files': {}, 'uploaded': {}}
        write_note(self.folder, note)
        with self.assertRaisesRegex(BackupError, 'cirro backup create'):
            engine.verify(self.remote, self.folder, say=self.say)


class TestNote(BackupTestCase):
    def test_newer_note_versions_are_refused(self):
        (self.folder / NOTE_NAME).write_text(json.dumps({'version': NOTE_VERSION + 1}))
        with self.assertRaisesRegex(BackupError, 'newer version'):
            read_note(self.folder)

    def test_notes_from_the_uploader_app_are_left_alone(self):
        self.write('a.txt', 'a')
        app_note = json.dumps({'version': 3, 'backups': [{'dataset_id': 'ds-app'}]})
        (self.folder / NOTE_NAME).write_text(app_note)
        for command in (self.create, self.states, lambda: engine.verify(self.remote, self.folder, say=self.say)):
            with self.assertRaisesRegex(BackupError, 'Cirro Uploader app'):
                command()
        self.assertEqual((self.folder / NOTE_NAME).read_text(), app_note)

    def test_the_lock_file_is_shared_with_those_who_can_write_to_the_folder(self):
        self.folder.chmod(0o770)
        with locked(self.folder):
            pass
        self.assertEqual(stat.S_IMODE((self.folder / LOCK_NAME).stat().st_mode), 0o660)

    def test_lock_problems_say_what_is_wrong(self):
        with patch('fcntl.lockf', side_effect=OSError(errno.ENOLCK, 'No locks available')):
            with self.assertRaisesRegex(BackupError, 'No locks available'):
                with locked(self.folder):
                    pass
        with patch('os.open', side_effect=PermissionError(errno.EACCES, 'Permission denied')):
            with self.assertRaisesRegex(BackupError, 'needs to write to the folder'):
                with locked(self.folder):
                    pass

    def test_a_second_process_cant_take_the_lock(self):
        holder = subprocess.Popen(
            [sys.executable, '-c',
             'import fcntl, os, sys, time\n'
             'fd = os.open(sys.argv[1], os.O_RDWR | os.O_CREAT)\n'
             'fcntl.lockf(fd, fcntl.LOCK_EX)\n'
             'print("locked", flush=True)\n'
             'time.sleep(30)\n',
             str(self.folder / LOCK_NAME)],
            stdout=subprocess.PIPE, text=True)
        try:
            self.assertEqual(holder.stdout.readline().strip(), 'locked')
            with self.assertRaisesRegex(BackupError, 'Another cirro backup command'):
                with locked(self.folder):
                    pass
        finally:
            holder.kill()
            holder.wait()
        with locked(self.folder):
            pass


class TestCompare(BackupTestCase):
    def test_outcomes(self):
        path = self.write('a.txt', 'alpha')
        fp = scan_folder(self.folder).files['a.txt']
        good = ('CRC64NVME', get_checksum(path, 'CRC64NVME'))
        self.assertEqual(engine.compare(path, fp, good), 'match')
        self.assertEqual(engine.compare(path, fp, ('CRC64NVME', 'AAAAAAAAAAA=')), 'differs')
        self.assertEqual(engine.compare(path, fp, None), 'unavailable')
        self.assertEqual(engine.compare(path, fp, ('SHA256', 'abc')), 'unavailable')
        path.write_text('alpha!')
        self.assertEqual(engine.compare(path, fp, good), 'changed')


class TestCli(BackupTestCase):
    def invoke(self, *args):
        with patch('cirro.cli.backup._remote', return_value=self.remote):
            result = CliRunner().invoke(run, ['backup', *args], catch_exceptions=False)
        return result

    def test_create_then_status(self):
        self.write('a.txt', 'alpha')
        self.write('.hidden/b.txt', 'beta')

        result = self.invoke('create', str(self.folder), '--project', 'Genomics')
        self.assertEqual(result.exit_code, 0, result.output)
        self.write('c.txt', 'gamma')

        result = self.invoke('status', str(self.folder), '--state', 'new')
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertIn('Backed up to project Genomics', result.output)
        self.assertIn('Hidden folders left out: .hidden', result.output)
        self.assertIn('new\tc.txt', result.output)
        self.assertNotIn('synced\ta.txt', result.output)

    def test_errors_exit_with_a_message(self):
        result = self.invoke('status', str(self.folder))
        self.assertEqual(result.exit_code, 1)
        self.assertIn("isn't inside a backed-up folder", result.output)

    def test_the_resume_command_it_suggests_works(self):
        self.write('a.txt', 'alpha')
        self.remote.fail_upload_after = 0
        result = self.invoke('create', str(self.folder), '--project', 'Genomics')
        self.assertEqual(result.exit_code, 1)
        self.assertIn('network went away', result.output)
        command = result.output.split('`')[1]
        self.assertIn(command, self.invoke('status', str(self.folder)).output)

        self.remote.fail_upload_after = None
        result = self.invoke(*command.split()[2:])
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertIn('1 match Cirro by checksum', result.output)

    def test_a_new_backup_needs_a_project(self):
        self.write('a.txt', 'alpha')
        result = self.invoke('create', str(self.folder))
        self.assertEqual(result.exit_code, 1)
        self.assertIn('--project', result.output)
        self.assertFalse((self.folder / NOTE_NAME).exists())

    def test_failures_and_differences_are_spelled_out(self):
        self.write('a.txt', 'alpha')
        self.create()
        self.remote.datasets['ds-0']['checksums']['a.txt'] = 'AAAAAAAAAAA='
        result = self.invoke('verify', str(self.folder))
        self.assertIn('1 files differ from Cirro:\n  a.txt\n', result.output)

        error = ClientError({'Error': {'Code': '503', 'Message': 'Slow Down'}}, 'HeadObject')
        with patch.object(self.remote, 'checksum', side_effect=error):
            result = self.invoke('verify', str(self.folder))
        self.assertEqual(result.exit_code, 1)
        self.assertIn('Slow Down', result.output)


class TestCirroRemote(BackupTestCase):
    def test_upload_goes_through_the_sdk(self):
        self.write('a.txt', 'alpha')
        self.write('sub dir/b.txt', 'beta')
        s3_client = MagicMock()
        files = FileService(api_client=None, checksum_method=None, transfer_retries=1)
        datasets = DatasetService(api_client=None, file_service=files)
        with patch.object(files, '_generate_s3_client', return_value=s3_client), \
                patch.object(datasets, 'get', return_value=SimpleNamespace(s3='s3://bucket/datasets/ds-0')):
            remote = CirroRemote(SimpleNamespace(datasets=datasets), threads=1)
            remote.upload(PROJECT[0], 'ds-0', self.folder, ['a.txt', 'sub dir/b.txt'])

        sent = {call.kwargs['key']: call.kwargs['file_path'] for call in s3_client.upload_file.call_args_list}
        self.assertEqual(sent, {'datasets/ds-0/data/a.txt': self.folder / 'a.txt',
                                'datasets/ds-0/data/sub dir/b.txt': self.folder / 'sub dir/b.txt'})

    def test_checksums_share_one_client(self):
        stats = {'data/whole.txt': {'ChecksumCRC64NVME': 'AAA=', 'ChecksumType': 'FULL_OBJECT'},
                 'data/parts.txt': {'ChecksumSHA256': 'BBB=-2', 'ChecksumType': 'COMPOSITE'},
                 'data/old.txt': {'ETag': 'x'}}

        def get_file_stats(bucket, key):
            rel = key.removeprefix('datasets/ds-0/')
            if bucket != 'bucket' or rel not in stats:
                raise ClientError({'Error': {'Code': '403'}}, 'HeadObject')  # S3's answer without list access
            return stats[rel]

        cirro = MagicMock()
        cirro.datasets.get.return_value = SimpleNamespace(s3='s3://bucket/datasets/ds-0')
        with patch('cirro.backup.remote.S3Client') as s3_client:
            s3_client.return_value.get_file_stats.side_effect = get_file_stats
            remote = CirroRemote(cirro)
            found = [remote.checksum(PROJECT[0], 'ds-0', path)
                     for path in ('whole.txt', 'parts.txt', 'old.txt')]
            with self.assertRaises(NotInCirro):
                remote.checksum(PROJECT[0], 'ds-0', 'absent.txt')

        self.assertEqual(found, [('CRC64NVME', 'AAA='), None, None])
        s3_client.assert_called_once()

    def test_a_deleted_dataset_has_no_status(self):
        cirro = MagicMock()
        remote = CirroRemote(cirro)
        for status, expected in ((Status.PENDING, Status.PENDING), (Status.COMPLETED, Status.COMPLETED),
                                 (Status.DELETE, None), (Status.DELETING, None), (Status.DELETED, None)):
            cirro.datasets.get.return_value = SimpleNamespace(status=status)
            self.assertEqual(remote.dataset_status(PROJECT[0], 'ds-0'), expected)
