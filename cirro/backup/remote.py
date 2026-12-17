"""
What the backup engine asks of Cirro, over the SDK.

Tests swap in a fake with the same methods, so every method here needs one there too.
"""
import threading
from functools import partial
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import httpx
from botocore.exceptions import BotoCoreError, ClientError
from cirro_api_client.v1.api.processes import validate_file_requirements
from cirro_api_client.v1.errors import CirroException, NotFoundException, UnexpectedStatus
from cirro_api_client.v1.models import (Executor, Process, Status, UploadDatasetRequest,
                                        ValidateFileRequirementsRequest)

from cirro.backup.note import BackupError
from cirro.cirro_client import CirroApi
from cirro.clients.s3 import S3Client
from cirro.config import Constants
from cirro.file_utils import download_directory
from cirro.models.file import FileAccessContext

# Cirro's data type for files of any kind
GENERIC_DATA_TYPE = 'custom_dataset'
# Cirro keeps a deleted dataset's record, with one of these statuses
DELETED_STATUSES = (Status.DELETE, Status.DELETING, Status.DELETED)
# What a call to Cirro or S3 raises when the network, the sign-in or the service fails; the SDK
# raises RuntimeError for failed uploads and expired sign-ins
REMOTE_ERRORS = (CirroException, UnexpectedStatus, httpx.HTTPError, BotoCoreError, ClientError, OSError, RuntimeError)
# More than any dataset holds: the SDK's default listing stops at 100,000 files
LISTING_LIMIT = 100_000_000


class NotInCirro(Exception):
    """The file isn't in the dataset, or the user can't read it there."""


class CirroRemote:
    def __init__(self, cirro: CirroApi, threads: int = Constants.default_transfer_threads):
        self._cirro = cirro
        self.threads = threads
        self._dataset_files_cache: Dict[str, Tuple[FileAccessContext, S3Client]] = {}
        self._dataset_files_lock = threading.Lock()

    def find_project(self, name_or_id: str) -> Tuple[str, str]:
        """(id, name) of the project with that name or ID"""
        for project in self._cirro.projects.list():
            if name_or_id in (project.id, project.name):
                return project.id, project.name
        raise BackupError(f"No project named {name_or_id!r}")

    def data_types(self) -> List[Process]:
        return self._cirro.processes.list(process_type=Executor.INGEST)

    def check_file_rules(self, process_id: str, files: List[str],
                         sample_sheet: Optional[str]) -> Tuple[bool, Optional[str]]:
        """
        (whether the data type has file rules, why `files` don't meet them or None if they do).
        Cirro checks these rules only here; it accepts any files on upload.
        """
        requirements = validate_file_requirements.sync(
            process_id=process_id,
            body=ValidateFileRequirementsRequest(file_names=files, sample_sheet=sample_sheet),
            client=self._cirro.api_client
        )
        errors = [requirements.error_msg] if requirements.error_msg else []
        errors += [f"{rule.description}: {rule.error_msg}"
                   for rule in requirements.allowed_data_types if rule.error_msg]
        return bool(requirements.allowed_data_types), '; '.join(errors) or None

    def create_dataset(self, project_id: str, process_id: str, name: str, description: str,
                       files: List[str]) -> str:
        response = self._cirro.datasets.create(project_id, UploadDatasetRequest(
            name=name,
            process_id=process_id,
            description=description,
            expected_files=files
        ))
        return response.id

    def upload(self, project_id: str, dataset_id: str, folder: Path, files: List[str]):
        self._cirro.datasets.upload_files(project_id=project_id, dataset_id=dataset_id,
                                          directory=str(folder), files=files, threads=self.threads)

    def dataset_status(self, project_id: str, dataset_id: str) -> Optional[Status]:
        """The dataset's status, or None if it was deleted"""
        try:
            dataset = self._cirro.datasets.get(project_id, dataset_id)
        except NotFoundException:
            return None
        return None if dataset is None or dataset.status in DELETED_STATUSES else dataset.status

    def dataset_creator(self, project_id: str, dataset_id: str) -> str:
        return self._cirro.datasets.get(project_id, dataset_id).created_by

    def retention_days(self, project_id: str) -> int:
        """How long the project keeps a deleted dataset's files before erasing them"""
        return self._cirro.projects.get(project_id).settings.retention_policy_days

    def find_dataset(self, dataset_id: str) -> Tuple[str, Status]:
        """(project ID, status) of a dataset known only by its ID"""
        for project in self._cirro.projects.list():
            status = self.dataset_status(project.id, dataset_id)
            if status is not None:
                return project.id, status
        raise BackupError(f"No dataset {dataset_id} in any project you can see")

    def list_files(self, project_id: str, dataset_id: str) -> Dict[str, int]:
        """Size of each file in an ingested dataset, by path within the backed-up folder"""
        listing = self._cirro.datasets.get_assets_listing(project_id, dataset_id, file_limit=LISTING_LIMIT)
        return {f.normalized_path: f.size for f in listing.files}

    def download(self, project_id: str, dataset_id: str, files: List[str], folder: Path) -> Dict[str, Path]:
        """Download these files of the dataset under `folder`; returns where each one went"""
        location, s3_client = self._dataset_files(project_id, dataset_id)
        paths = download_directory(str(folder), files, s3_client, location.bucket, f'{location.prefix}/data',
                                   threads=self.threads)
        return dict(zip(files, paths))

    def checksum(self, project_id: str, dataset_id: str, path: str) -> Optional[Tuple[str, str]]:
        """
        (algorithm, base64 value) of the file's copy in Cirro, or None if Cirro has no
        whole-file checksum for it. Raises NotInCirro if it can't be found.

        Reads the object directly rather than the dataset's file listing, which Cirro only
        builds once a dataset is ingested.
        """
        location, s3_client = self._dataset_files(project_id, dataset_id)
        try:
            stats = s3_client.get_file_stats(bucket=location.bucket, key=f'{location.prefix}/data/{path}')
        except ClientError as err:
            # Download credentials can't list the bucket, so S3 answers 403 for a missing object
            if err.response.get('Error', {}).get('Code') in ('403', '404'):
                raise NotInCirro(path) from err
            raise
        if stats.get('ChecksumType', 'FULL_OBJECT') != 'FULL_OBJECT':
            return None
        key = next((k for k in stats if k.startswith('Checksum') and k != 'ChecksumType'), None)
        return (key[len('Checksum'):], stats[key]) if key else None

    def _dataset_files(self, project_id: str, dataset_id: str) -> Tuple[FileAccessContext, S3Client]:
        """
        Where the dataset's files are, and one S3 client to read them with. Building a client
        and its connection takes far longer than a lookup, so every lookup shares it.
        """
        with self._dataset_files_lock:
            if dataset_id not in self._dataset_files_cache:
                location = FileAccessContext.download(project_id, self._cirro.datasets.get(project_id, dataset_id).s3)
                s3_client = S3Client(partial(self._cirro.file.get_access_credentials, location), threads=self.threads)
                self._dataset_files_cache[dataset_id] = location, s3_client
            return self._dataset_files_cache[dataset_id]
