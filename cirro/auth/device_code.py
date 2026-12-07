import json
import logging
import os
import sys
import threading
import time
from datetime import datetime, timedelta
from io import StringIO
from pathlib import Path
from typing import Optional, Union
from typing import TYPE_CHECKING

import boto3
import jwt
import requests
from botocore.exceptions import ClientError
from cirro_api_client.cirro_auth import AuthMethod, RefreshableTokenAuth

if TYPE_CHECKING:
    from msal_extensions.persistence import BasePersistence

from cirro.auth.base import AuthInfo
from cirro.auth.oauth_models import DeviceTokenResponse, OAuthTokenResponse
from cirro.config import Constants

logger = logging.getLogger()


TOKEN_STORES = ('keyring', 'file')


class _PlainTokenFile:
    """
    The saved login as a plain file, readable only by its owner.

    Saves go through a temporary file and a rename, so another process reading at the
    same moment never sees a half-written file (which it would treat as invalid and delete).
    """
    def __init__(self, location: str):
        self._location = Path(location)
        self._location.parent.mkdir(parents=True, exist_ok=True)

    def load(self) -> str:
        return self._location.read_text()

    def save(self, content: str):
        tmp = self._location.with_name(f'.{self._location.name}.{os.getpid()}.tmp')
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, 'w') as handle:
            handle.write(content)
        os.replace(tmp, self._location)

    def get_location(self) -> str:
        return str(self._location)


def _build_token_persistence(location: str, token_store: str):
    if token_store == 'file':
        return _PlainTokenFile(location)
    try:
        if sys.platform.startswith('win'):
            from msal_extensions import FilePersistenceWithDataProtection
            return FilePersistenceWithDataProtection(location)
        if sys.platform.startswith('darwin'):
            from msal_extensions import KeychainPersistence
            return KeychainPersistence(location, service_name='cirro-client')
        if sys.platform.startswith('linux'):
            from msal_extensions import LibsecretPersistence
            return LibsecretPersistence(location)
        raise RuntimeError(f"Unsupported platform: {sys.platform}")
    except Exception:
        logger.debug("Encryption unavailable. Opting in to plain text.")
        return _PlainTokenFile(location)


def _initialize_auth_flow(client_id: str, auth_endpoint: str) -> DeviceTokenResponse:
    params = {'client_id': client_id}
    resp = requests.post(f'{auth_endpoint}/device-code', params=params)
    resp.raise_for_status()
    flow: DeviceTokenResponse = resp.json()
    return flow


def _await_completion(client_id: str, auth_endpoint: str, flow: DeviceTokenResponse):
    device_expiry = datetime.fromisoformat(flow['expiry'])

    params = {
        'client_id': client_id,
        'device_code': flow['device_code'],
        'grant_type': 'urn:ietf:params:oauth:grant-type:device_code'
    }

    auth_status = 'authorization_pending'
    while auth_status == 'authorization_pending':
        time.sleep(flow['interval'])
        if device_expiry < datetime.now().astimezone():
            raise RuntimeError('Authentication timed out')

        resp = requests.post(f'{auth_endpoint}/token', params=params)
        token_result: OAuthTokenResponse = resp.json()
        auth_status = token_result.get('message')
        logger.debug(auth_status)

        if 'access_token' in token_result:
            return token_result

    raise RuntimeError(f'error authenticating {auth_status}')


def _authenticate(client_id: str, auth_endpoint: str, auth_io: Optional[StringIO] = None):
    flow = _initialize_auth_flow(client_id=client_id, auth_endpoint=auth_endpoint)
    if auth_io is None:
        print(flow['message'])
    else:
        auth_io.write(flow['message'])
    return _await_completion(client_id=client_id, auth_endpoint=auth_endpoint, flow=flow)


class DeviceCodeAuth(AuthInfo):
    """
    Authenticates to Cirro by asking
    the user to enter a verification code on the portal website

    :param client_id: The client ID for the OAuth application
    :param region: The AWS region where the Cognito user pool is located
    :param auth_endpoint: The endpoint for the OAuth authorization server
    :param enable_cache: Optionally enable cache to avoid re-authentication
    :param token_store: Where a cached login is kept: 'keyring' (the operating system's
        secure store, or a plain file where there is none) or 'file' (always the plain file
        <client_id>.token.dat in the Cirro home folder, for tools that read it directly)
    :param auth_io: Optionally provide a StringIO object for the authentication link
    :param await_completion:
        If True, block until the user completes the authorization.
            If auth_io is provided, the authorization message will be written to that buffer.
            If auth_io is not provided, the authorization message will be printed.
        If False, the object will be instantiated without fully completing the authorization.
            The authorization message can be accessed using the .auth_message property.
            Then, the await_completion() method must be run to complete the process.

    Implements the OAuth device code flow
    This is the preferred way to authenticate
    """
    def __init__(
        self,
        client_id: str,
        region: str,
        auth_endpoint: str,
        enable_cache=False,
        auth_io: Optional[StringIO] = None,
        await_completion=True,
        token_store: str = 'keyring'
    ):
        if token_store not in TOKEN_STORES:
            raise ValueError(f"token_store must be one of {', '.join(TOKEN_STORES)}, not {token_store!r}")
        self.client_id = client_id
        self.auth_endpoint = auth_endpoint
        self.region = region
        self._token_info: Optional[OAuthTokenResponse] = None
        self._persistence: Optional[Union[BasePersistence, _PlainTokenFile]] = None
        self._flow: Optional[DeviceTokenResponse] = None
        self._token_path = Path(Constants.home, f'{client_id}.token.dat').expanduser()

        if enable_cache:
            self._persistence = _build_token_persistence(str(self._token_path), token_store)
            self._token_info = self._load_token_info()

        # Check saved token for change in endpoint
        if self._token_info and self._token_info.get('client_id') != client_id:
            logger.debug('Different client ID found, clearing saved token info')
            self._clear_token_info()

        # Check saved token for refresh token expiry
        if self._token_info and self._token_info.get('refresh_expires_in'):
            refresh_expiry_threshold = datetime.fromtimestamp(self._token_info.get('refresh_expires_in'))\
                                       - timedelta(hours=12)
            if refresh_expiry_threshold < datetime.now():
                logger.debug('Refresh token expiry is too soon, re-authenticating')
                self._clear_token_info()

        if not self._token_info:
            if await_completion:
                self._token_info = _authenticate(client_id=client_id, auth_endpoint=auth_endpoint, auth_io=auth_io)
            else:
                self._flow = _initialize_auth_flow(client_id=client_id, auth_endpoint=auth_endpoint)

        if self._token_info:
            self._save_token_info()
            self._update_token_metadata()
            self._get_token_lock = threading.Lock()

    @property
    def auth_message(self):
        """
        If the DeviceCodeAuth was instantiated with await_completion=False,
        then the authorization message will be populated by this property.
        """
        if self._flow is None:
            raise ValueError("The DeviceTokenResponse is not available")
        else:
            return self._flow["message"]

    @property
    def auth_message_markdown(self):
        """
        Markdown syntax for the authorization message, so that links are rendered appropriately.
        """
        return " ".join([
            (
                f"[{part}]({part})"
                if part.startswith("http")
                else part
            )
            for part in self.auth_message.split(" ")
        ])

    def await_completion(self):
        """Block until the user completes the authorization process."""
        self._token_info = _await_completion(
            client_id=self.client_id,
            auth_endpoint=self.auth_endpoint,
            flow=self._flow
        )
        self._save_token_info()
        self._update_token_metadata()
        self._get_token_lock = threading.Lock()

    def get_auth_method(self) -> AuthMethod:
        return RefreshableTokenAuth(token_getter=lambda: self._get_token()['access_token'])

    def get_current_user(self) -> str:
        return self._username

    def _get_token(self):
        with self._get_token_lock:
            # Refresh access token using refresh token
            if datetime.now() > self.access_token_expiry:
                self._refresh_access_token()

        return self._token_info

    def _refresh_access_token(self):
        try:
            cognito = boto3.client('cognito-idp', region_name=self.region)
            resp = cognito.initiate_auth(
                ClientId=self.client_id,
                AuthFlow='REFRESH_TOKEN_AUTH',
                AuthParameters={
                    'REFRESH_TOKEN': self._token_info['refresh_token']
                }
            )
            logger.debug('Successfully refreshed token')
        except ClientError as err:
            logger.warning(err)
            self._clear_token_info()
            raise RuntimeError('Failed to refresh token, please reauthenticate')

        auth_result = resp['AuthenticationResult']
        self._token_info['access_token'] = auth_result['AccessToken']
        self._token_info['id_token'] = auth_result['IdToken']
        self._save_token_info()
        self._update_token_metadata()

    def _update_token_metadata(self):
        decoded_access_token = jwt.decode(self._token_info['access_token'],
                                          options={"verify_signature": False})
        self.access_token_expiry = datetime.fromtimestamp(decoded_access_token['exp'])
        self._username = decoded_access_token['username']

    def _load_token_info(self) -> Optional[OAuthTokenResponse]:
        if not self._persistence or not self._token_path.exists():
            return None

        try:
            token_info = json.loads(self._persistence.load())
        except (json.JSONDecodeError, ValueError):
            logger.debug('Saved token file is empty or invalid, clearing it')
            self._clear_token_info()
            return None

        if 'access_token' not in token_info:
            return None

        return token_info

    def _save_token_info(self):
        if not self._persistence:
            return

        self._persistence.save(json.dumps(self._token_info))

    def _clear_token_info(self):
        if not self._persistence:
            return

        Path(self._persistence.get_location()).unlink(missing_ok=True)
        self._token_info = None
