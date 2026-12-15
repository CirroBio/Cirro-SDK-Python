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
from click.testing import CliRunner

from cirro.auth.device_code import _build_token_persistence, _PlainTokenFile, DeviceCodeAuth
from cirro.backup import engine
from cirro.backup.note import BackupError, NOTE_VERSION, locked, read_note, write_note
from cirro.backup.remote import GENERIC_DATA_TYPE, CirroRemote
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
    as S3 does. Has the same methods as cirro.backup.remote.CirroRemote.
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
                                     'description': description, 'expected': list(files), 'checksums': {}}
        return dataset_id

    def upload(self, project_id, dataset_id, folder, files):
        if self.fail_upload_after is not None and len(self.uploads) >= self.fail_upload_after:
            raise ConnectionError('network went away')
        self.uploads.append((dataset_id, list(files)))
        for rel in files:
            dst = self.store / dataset_id / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(Path(folder, rel), dst)
            self.datasets[dataset_id]['checksums'][rel] = get_checksum(dst, 'CRC64NVME')

    def dataset_exists(self, project_id, dataset_id):
        return dataset_id in self.datasets

    def list_files(self, project_id, dataset_id):
        return {rel: (self.store / dataset_id / rel).stat().st_size
                for rel in self.datasets[dataset_id]['checksums']}

    def checksum(self, project_id, dataset_id, path):
        value = self.datasets[dataset_id]['checksums'].get(path)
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

        dataset_id = self.create(data_type=TEXT_TYPE)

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
            with self.assertRaises(ConnectionError):
                self.create()
            self.write('late.txt', 'added after the dataset was created')
            self.remote.fail_upload_after = None
            dataset_id = self.create()

        self.assertEqual(dataset_id, 'ds-0')
        self.assertEqual([files for _, files in self.remote.uploads], [['f0.txt'], ['f1.txt'], ['f2.txt']])
        self.assertEqual(self.states()['late.txt'], 'new')

    def test_resume_stops_when_a_listed_file_is_gone(self):
        self.write('a.txt', 'a')
        self.write('b.txt', 'b')
        self.remote.fail_upload_after = 0
        with self.assertRaises(ConnectionError):
            self.create()
        (self.folder / 'b.txt').unlink()
        self.remote.fail_upload_after = None
        with self.assertRaisesRegex(BackupError, 'starting with b.txt'):
            self.create()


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
        self.first = self.create()

    def test_reports_differences_and_missing_files(self):
        self.remote.datasets[self.first]['checksums']['a.txt'] = 'AAAAAAAAAAA='
        (self.folder / 'b.txt').unlink()

        result = engine.verify(self.remote, self.folder, say=self.say)

        self.assertEqual(result.differs, ['a.txt'])
        self.assertEqual(result.missing, ['b.txt'])
        self.assertEqual(self.states()['a.txt'], 'changed')

    def test_every_file_is_checked_across_batches(self):
        self.remote.datasets[self.first]['checksums']['b.txt'] = 'AAAAAAAAAAA='
        with patch.object(engine, 'CHECK_BATCH_FILES', 1):
            result = engine.verify(self.remote, self.folder, say=self.say)
        self.assertEqual(result.outcomes, {'match': 1, 'differs': 1})
        self.assertEqual(self.states(), {'a.txt': 'synced', 'b.txt': 'changed'})

    def test_stops_when_a_dataset_was_deleted_in_cirro(self):
        del self.remote.datasets[self.first]
        with self.assertRaisesRegex(BackupError, 'no longer exists in Cirro'):
            engine.verify(self.remote, self.folder, say=self.say)

    def app_note(self, *update_ids):
        backups = [{'dataset_id': dataset_id, 'project_id': PROJECT[0], 'project_name': PROJECT[1],
                    'dataset_name': 'run1', 'process_id': GENERIC_DATA_TYPE, 'update_number': i,
                    'uploaded_at': '2026-11-01T00:00:00+00:00'}
                   for i, dataset_id in enumerate([self.first, *update_ids])]
        (self.folder / NOTE_NAME).write_text(json.dumps({
            'version': 3, 'backups': backups, 'deleted': {},
            'offloaded': {'gone.txt': {'size': 3, 'dataset_id': self.first}}}))

    def test_converts_a_note_from_the_uploader_app(self):
        self.app_note()
        with self.assertRaisesRegex(BackupError, 'Run `cirro backup verify`'):
            self.states()

        engine.verify(self.remote, self.folder, say=self.say)

        note = read_note(self.folder)
        self.assertEqual(note.dataset['id'], self.first)
        self.assertEqual(self.states(), {'a.txt': 'synced', 'b.txt': 'synced', 'gone.txt': 'freed'})

    def test_app_backups_with_updates_are_refused(self):
        self.app_note('ds-update')
        with self.assertRaisesRegex(BackupError, 'with updates'):
            engine.verify(self.remote, self.folder, say=self.say)

    def test_unfinished_upload_must_be_finished_first(self):
        note = read_note(self.folder)
        note.pending = {'files': [], 'uploaded': {}}
        write_note(self.folder, note)
        with self.assertRaisesRegex(BackupError, 'cirro backup create'):
            engine.verify(self.remote, self.folder, say=self.say)


class TestNote(BackupTestCase):
    def test_newer_note_versions_are_refused(self):
        (self.folder / NOTE_NAME).write_text(json.dumps({'version': NOTE_VERSION + 1}))
        with self.assertRaisesRegex(BackupError, 'newer version'):
            read_note(self.folder)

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
                raise ClientError({'Error': {'Code': '404'}}, 'HeadObject')
            return stats[rel]

        cirro = MagicMock()
        cirro.datasets.get.return_value = SimpleNamespace(s3='s3://bucket/datasets/ds-0')
        with patch('cirro.backup.remote.S3Client') as s3_client:
            s3_client.return_value.get_file_stats.side_effect = get_file_stats
            remote = CirroRemote(cirro)
            found = [remote.checksum(PROJECT[0], 'ds-0', path)
                     for path in ('whole.txt', 'parts.txt', 'old.txt', 'absent.txt')]

        self.assertEqual(found, [('CRC64NVME', 'AAA='), None, None, None])
        s3_client.assert_called_once()


class TestPlainTokenFile(unittest.TestCase):
    def test_file_store_saves_atomically_and_privately(self):
        with tempfile.TemporaryDirectory() as tmp:
            location = str(Path(tmp, 'client.token.dat'))
            store = _build_token_persistence(location, 'file')
            self.assertIsInstance(store, _PlainTokenFile)
            store.save('{"access_token": "x"}')
            self.assertEqual(store.load(), '{"access_token": "x"}')
            self.assertEqual(stat.S_IMODE(os.stat(location).st_mode), 0o600)
            self.assertEqual(os.listdir(tmp), ['client.token.dat'])

    def test_unknown_store_is_refused(self):
        with self.assertRaisesRegex(ValueError, 'token_store'):
            DeviceCodeAuth(client_id='c', region='r', auth_endpoint='e', token_store='cloud')
