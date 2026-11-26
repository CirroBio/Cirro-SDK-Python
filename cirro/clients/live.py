"""
Real-time subscriptions to Cirro, using the AWS AppSync websocket protocol.

https://docs.aws.amazon.com/appsync/latest/devguide/real-time-websocket-client.html
"""
import base64
import json
import logging
import random
import re
import threading
import time
import uuid
from contextlib import closing
from dataclasses import dataclass
from typing import Any, Callable, Dict, Generic, Iterator, Optional, TypeVar
from urllib.parse import urlencode, urlparse

from cirro_api_client import RefreshableTokenAuth, TokenAuth
from cirro_api_client.cirro_auth import AuthMethod

logger = logging.getLogger(__name__)

T = TypeVar('T')

_STANDARD_ENDPOINT = re.compile(r'^\w+\.appsync-api\.[\w-]+\.amazonaws\.com(\.cn)?$')
_SUBPROTOCOL = 'graphql-ws'
_DEFAULT_KEEPALIVE_TIMEOUT_MS = 300_000
_POLL_INTERVAL_S = 1.0


class SubscriptionError(RuntimeError):
    """
    The server rejected the subscription (e.g. unauthorized, invalid query).
    Retrying will not help, so this is raised immediately.
    """


class ConnectionLostError(RuntimeError):
    """
    The connection dropped and could not be re-established within the reconnect policy.
    """


class _RetryableError(Exception):
    """Internal: a transient failure that should trigger a reconnect"""


@dataclass
class ReconnectPolicy:
    """
    Controls how a dropped connection is re-established.

    Delays grow exponentially (`initial_delay * 2^n`, capped at `max_delay`) with jitter.
    The attempt counter resets once a connection is successfully re-established.

    Args:
        max_attempts (int): Consecutive failed attempts before giving up, or `None` to retry forever
        initial_delay (float): Seconds to wait before the first retry
        max_delay (float): Upper bound on the wait between retries
    """
    max_attempts: Optional[int] = 10
    initial_delay: float = 1.0
    max_delay: float = 60.0

    def delay(self, attempt: int) -> float:
        base = min(self.max_delay, self.initial_delay * (2 ** (attempt - 1)))
        return random.uniform(base / 2, base)

    def exhausted(self, attempt: int) -> bool:
        return self.max_attempts is not None and attempt > self.max_attempts


def token_getter_from_auth(auth_method: AuthMethod) -> Optional[Callable[[], str]]:
    """Extract a function returning a (fresh) access token from an SDK auth method"""
    if isinstance(auth_method, RefreshableTokenAuth):
        return auth_method.token_getter
    if isinstance(auth_method, TokenAuth):
        return lambda: auth_method.token
    return None


def _resolve_endpoints(endpoint: str):
    """Returns (http host used for auth, realtime websocket url)"""
    if '://' not in endpoint:
        endpoint = f'https://{endpoint}'
    parsed = urlparse(endpoint)
    host = parsed.netloc

    if parsed.scheme in ('ws', 'wss'):
        return host.replace('appsync-realtime-api', 'appsync-api'), endpoint
    if _STANDARD_ENDPOINT.match(host):
        return host, f"wss://{host.replace('appsync-api', 'appsync-realtime-api')}{parsed.path or '/graphql'}"
    # Custom domain
    path = (parsed.path or '/graphql').rstrip('/')
    return host, f'wss://{host}{path}/realtime'


class LiveClient:
    """
    Low-level client for GraphQL subscriptions.
    Most users should use the higher-level methods, such as `cirro.projects.subscribe`.
    """

    def __init__(self,
                 endpoint: str,
                 token_getter: Callable[[], str],
                 reconnect_policy: Optional[ReconnectPolicy] = None):
        self._host, self._ws_url = _resolve_endpoints(endpoint)
        self._token_getter = token_getter
        self.reconnect_policy = reconnect_policy or ReconnectPolicy()

    def subscribe(self,
                  query: str,
                  variables: Dict[str, Any],
                  stop_event: Optional[threading.Event] = None,
                  on_reconnect: Optional[Callable[[], None]] = None) -> Iterator[Dict[str, Any]]:
        """
        Subscribe to a GraphQL subscription, yielding the `data` of each event.

        Blocks until `stop_event` is set, the server completes the subscription,
        or the generator is closed (e.g. by breaking out of the loop).

        Dropped connections (network errors, missed keep-alives, token expiry) are re-established
        according to `reconnect_policy`. Events sent while disconnected are *not* replayed,
        so use `on_reconnect` to re-sync any state you are tracking.

        Raises:
            SubscriptionError: the server rejected the connection or subscription
            ConnectionLostError: the reconnect policy was exhausted
        """
        stop_event = stop_event or threading.Event()
        attempt = 0
        has_connected = False

        while not stop_event.is_set():
            try:
                with closing(self._run_connection(query, variables, stop_event)) as events:
                    for event in events:
                        if event is _CONNECTED:
                            if has_connected:
                                logger.info('Subscription re-established')
                                if on_reconnect:
                                    _safe_call(on_reconnect)
                            has_connected = True
                            attempt = 0
                            continue
                        yield event
                return  # Stopped or completed by server
            except _RetryableError as e:
                attempt += 1
                if self.reconnect_policy.exhausted(attempt):
                    raise ConnectionLostError(f'Unable to reconnect after {attempt - 1} attempts: {e}') from e
                delay = self.reconnect_policy.delay(attempt)
                logger.warning('Subscription connection lost (%s), reconnecting in %.1fs (attempt %d)',
                               e, delay, attempt)
                if stop_event.wait(delay):
                    return

    def _run_connection(self, query, variables, stop_event) -> Iterator[Any]:
        try:
            from websockets.exceptions import ConnectionClosed, InvalidStatus, WebSocketException
            from websockets.sync.client import connect
        except ImportError as e:  # pragma: no cover
            raise ImportError('Subscriptions require the "websockets" package, install it with '
                              '`pip install websockets`') from e

        try:
            token = self._token_getter()
        except Exception as e:
            # e.g. refresh failure. Token refresh errors are surfaced, not retried forever
            raise SubscriptionError(f'Failed to get access token: {e}') from e

        auth = {'host': self._host, 'Authorization': token}
        url = self._ws_url + '?' + urlencode({
            'header': base64.b64encode(json.dumps(auth).encode()).decode(),
            'payload': base64.b64encode(b'{}').decode(),
        })

        try:
            ws = connect(url, subprotocols=[_SUBPROTOCOL], open_timeout=15, close_timeout=5).__enter__()
        except InvalidStatus as e:
            status = e.response.status_code
            if status in (401, 403):
                raise SubscriptionError(f'Not authorized to connect (HTTP {status})') from e
            raise _RetryableError(f'HTTP {status} during handshake') from e
        except (OSError, TimeoutError, WebSocketException) as e:
            raise _RetryableError(repr(e)) from e

        sub_id = str(uuid.uuid4())
        started = False
        try:
            ws.send(json.dumps({'type': 'connection_init'}))
            ack = _expect(ws, 'connection_ack', timeout=15)
            keepalive_timeout = (ack.get('payload') or {}).get('connectionTimeoutMs',
                                                               _DEFAULT_KEEPALIVE_TIMEOUT_MS) / 1000

            ws.send(json.dumps({
                'id': sub_id,
                'type': 'start',
                'payload': {
                    'data': json.dumps({'query': query, 'variables': variables}),
                    'extensions': {'authorization': auth},
                },
            }))

            last_message = time.monotonic()
            while not stop_event.is_set():
                try:
                    raw = ws.recv(timeout=_POLL_INTERVAL_S)
                except TimeoutError:
                    if time.monotonic() - last_message > keepalive_timeout:
                        raise _RetryableError('keep-alive timeout')
                    continue

                last_message = time.monotonic()
                try:
                    msg = json.loads(raw)
                except ValueError:
                    logger.warning('Ignoring malformed message: %r', raw)
                    continue
                msg_type = msg.get('type')

                if msg_type == 'ka':
                    continue
                if msg.get('id') not in (None, sub_id):
                    continue
                if msg_type == 'start_ack':
                    started = True
                    yield _CONNECTED
                elif msg_type == 'data':
                    yield (msg.get('payload') or {}).get('data') or {}
                elif msg_type == 'complete':
                    return
                elif msg_type in ('error', 'connection_error'):
                    errors = _format_errors(msg)
                    # Errors before the subscription starts are a problem with the request itself.
                    # Errors afterward (e.g. token expiry) are worth reconnecting for.
                    if started:
                        raise _RetryableError(errors)
                    raise SubscriptionError(errors)
        except ConnectionClosed as e:
            raise _RetryableError(f'connection closed ({e})') from e
        except (OSError, WebSocketException) as e:
            raise _RetryableError(repr(e)) from e
        finally:
            try:
                if started:
                    ws.send(json.dumps({'type': 'stop', 'id': sub_id}))
            except Exception:
                pass
            ws.close()


_CONNECTED = object()


def _expect(ws, expected_type: str, timeout: float) -> Dict[str, Any]:
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise _RetryableError(f'timed out waiting for {expected_type}')
        try:
            msg = json.loads(ws.recv(timeout=remaining))
        except TimeoutError:
            continue
        if msg.get('type') == expected_type:
            return msg
        if msg.get('type') in ('connection_error', 'error'):
            raise SubscriptionError(_format_errors(msg))


def _format_errors(msg: Dict[str, Any]) -> str:
    errors = (msg.get('payload') or {}).get('errors') or []
    parts = [f"{e.get('errorType', 'Error')}: {e.get('message', '')}".strip(': ') for e in errors]
    return '; '.join(parts) or json.dumps(msg)


def _safe_call(fn, *args):
    try:
        fn(*args)
    except Exception:
        logger.exception('Error in subscription callback')


class Subscription(Generic[T]):
    """
    Handle to a subscription running on a background thread.

    Use `unsubscribe()` (or a `with` block) to stop it.

    ```python
    with cirro.projects.subscribe(project_id, callback=print):
        ...  # do other work while updates arrive
    ```
    """

    def __init__(self,
                 source: Callable[[threading.Event], Iterator[T]],
                 callback: Callable[[T], None],
                 on_error: Optional[Callable[[Exception], None]] = None,
                 name: str = 'cirro-subscription'):
        self._stop_event = threading.Event()
        self._source = source
        self._callback = callback
        self._on_error = on_error
        self._error: Optional[Exception] = None
        self._thread = threading.Thread(target=self._run, name=name, daemon=True)
        self._thread.start()

    def _run(self):
        try:
            for item in self._source(self._stop_event):
                # An exception in user code should not tear down the subscription
                _safe_call(self._callback, item)
        except Exception as e:
            self._error = e
            if self._on_error:
                _safe_call(self._on_error, e)
            else:
                logger.error('Subscription stopped due to error: %s', e)

    @property
    def is_active(self) -> bool:
        """Whether the subscription is still running"""
        return self._thread.is_alive()

    @property
    def error(self) -> Optional[Exception]:
        """The error that terminated the subscription, if any"""
        return self._error

    def unsubscribe(self, timeout: Optional[float] = 10):
        """Stop receiving updates and wait for the background thread to exit"""
        self._stop_event.set()
        if threading.current_thread() is not self._thread:
            self._thread.join(timeout)

    def wait(self, timeout: Optional[float] = None):
        """
        Block until the subscription ends (unsubscribed, or failed).
        Re-raises the error that terminated it, if any.
        """
        self._thread.join(timeout)
        if self._error:
            raise self._error

    def __enter__(self) -> 'Subscription[T]':
        return self

    def __exit__(self, *exc):
        self.unsubscribe()
