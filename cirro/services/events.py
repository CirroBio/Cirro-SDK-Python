import threading
from typing import Callable, Iterable, Iterator, Optional, Union

from attr import define

from cirro.clients.live import LiveClient, Subscription
from cirro.models.project_update import ProjectUpdate, ProjectItemType, ChangeType
from cirro.services.base import BaseService

_ON_UPDATE_PROJECT = '''
subscription OnUpdateProject($projectId: String!) {
    onUpdateProject(projectId: $projectId) {
        projectId
        itemId
        itemType
        changeType
        detailsJson
    }
}
'''

ItemTypes = Optional[Iterable[Union[ProjectItemType, str]]]
ChangeTypes = Optional[Iterable[Union[ChangeType, str]]]


@define
class EventsService(BaseService):
    """
    Receive real-time updates about changes to resources in a project
    (datasets, workspaces, sheets, dashboards, etc.)

    Dropped connections are re-established automatically, but events sent while
    disconnected are not replayed: use `on_reconnect` to re-sync any state you're tracking.
    """
    _live_client: Optional[LiveClient] = None

    def stream(self,
               project_id: str,
               item_types: ItemTypes = None,
               change_types: ChangeTypes = None,
               on_reconnect: Optional[Callable[[], None]] = None,
               stop_event: Optional[threading.Event] = None) -> Iterator[ProjectUpdate]:
        """
        Listen for changes to resources in a project,
        blocking and yielding each update as it arrives.

        Stops when you `break` out of the loop or `stop_event` is set.

        Args:
            project_id (str): Project ID
            item_types: Only yield updates for these item types (default: all)
            change_types: Only yield updates for these change types (default: all)
            on_reconnect: Called after the connection has been re-established
            stop_event (threading.Event): Set this to stop listening from another thread

        Raises:
            cirro.clients.live.SubscriptionError: The subscription was rejected (e.g. no access to the project)
            cirro.clients.live.ConnectionLostError: The connection could not be re-established

        Example:
        ```python
        from cirro.models.project_update import ProjectItemType

        for update in cirro.events.stream(project_id, item_types=[ProjectItemType.DATASET]):
            print(update.change_type, update.item_id, update.status)
            if update.item_id == dataset_id and update.status == 'COMPLETED':
                break
        ```
        """
        live_client = self._require_live_client()
        item_filter = {ProjectItemType(t) for t in item_types} if item_types else None
        change_filter = {ChangeType(t) for t in change_types} if change_types else None
        return self._stream(live_client, project_id, item_filter, change_filter, on_reconnect, stop_event)

    def subscribe(self,
                  project_id: str,
                  callback: Callable[[ProjectUpdate], None],
                  item_types: ItemTypes = None,
                  change_types: ChangeTypes = None,
                  on_error: Optional[Callable[[Exception], None]] = None,
                  on_reconnect: Optional[Callable[[], None]] = None) -> Subscription[ProjectUpdate]:
        """
        Listen for changes to resources in a project on a background thread,
        calling `callback` for each update. Returns immediately.

        Exceptions raised by `callback` are logged and do not stop the subscription.
        If the subscription fails permanently (see `stream`), `on_error` is called
        and `Subscription.error` is set.

        Args:
            project_id (str): Project ID
            callback: Called with each `ProjectUpdate` (on the background thread)
            item_types: Only deliver updates for these item types (default: all)
            change_types: Only deliver updates for these change types (default: all)
            on_error: Called with the exception if the subscription fails permanently
            on_reconnect: Called after the connection has been re-established

        Example:
        ```python
        def handle(update):
            print(f"{update.item_type.value} {update.item_id} {update.change_type.value}")

        sub = cirro.events.subscribe(project_id, handle)
        ...
        sub.unsubscribe()

        # Or, scoped to a block
        with cirro.events.subscribe(project_id, handle):
            cirro.execution.run_analysis(...)
        ```
        """
        self._require_live_client()
        return Subscription(
            source=lambda stop_event: self.stream(project_id,
                                                  item_types=item_types,
                                                  change_types=change_types,
                                                  on_reconnect=on_reconnect,
                                                  stop_event=stop_event),
            callback=callback,
            on_error=on_error,
            name=f'cirro-events-{project_id}'
        )

    def _require_live_client(self) -> LiveClient:
        if self._live_client is None:
            raise RuntimeError('Real-time updates are not available for this Cirro instance or auth method')
        return self._live_client

    @staticmethod
    def _stream(live_client, project_id, item_filter, change_filter, on_reconnect, stop_event):
        events = live_client.subscribe(_ON_UPDATE_PROJECT,
                                       variables={'projectId': project_id},
                                       stop_event=stop_event,
                                       on_reconnect=on_reconnect)
        for data in events:
            payload = data.get('onUpdateProject')
            # Sanity check, same as the web app
            if not payload or payload.get('projectId') != project_id or not payload.get('itemId'):
                continue
            update = ProjectUpdate.from_payload(payload)
            if item_filter and update.item_type not in item_filter:
                continue
            if change_filter and update.change_type not in change_filter:
                continue
            yield update
