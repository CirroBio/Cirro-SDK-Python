import json
import logging
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)

_DATE_FIELDS = ('createdAt', 'updatedAt')


class ProjectItemType(str, Enum):
    """Type of resource within a project that changed"""
    DATASET = 'DATASET'
    PROJECT = 'PROJECT'
    WORKSPACE = 'WORKSPACE'
    SHARED_FILESYSTEM = 'SHAREDFILESYSTEM'
    SHEET = 'SHEET'
    DASHBOARD = 'DASHBOARD'
    UNKNOWN = 'UNKNOWN'

    @classmethod
    def _missing_(cls, value):
        # New item types added server-side should not break older SDK versions
        return cls.UNKNOWN


class ChangeType(str, Enum):
    """Kind of change that was made to the item"""
    INSERT = 'INSERT'
    MODIFY = 'MODIFY'
    REMOVE = 'REMOVE'
    UNKNOWN = 'UNKNOWN'

    @classmethod
    def _missing_(cls, value):
        return cls.UNKNOWN


@dataclass(frozen=True)
class ProjectUpdate:
    """
    A change to a resource within a project, received in real time.

    `details` holds the fields that the server sent for the item (camelCase keys, as returned by the API),
    with `createdAt` / `updatedAt` converted to `datetime`.
    For `MODIFY` events this may only be a partial view of the item;
    fetch the item (e.g. `cirro.datasets.get(...)`) if you need the full record.
    """
    project_id: str
    item_id: str
    item_type: ProjectItemType
    change_type: ChangeType
    details: Dict[str, Any] = field(default_factory=dict)
    raw_item_type: Optional[str] = None

    @property
    def status(self) -> Optional[str]:
        """Status of the item, if included in the update"""
        return self.details.get('status')

    @property
    def is_deleted(self) -> bool:
        """Whether the item was deleted (removed, or soft-deleted by setting its status)"""
        return self.change_type == ChangeType.REMOVE or self.status == 'DELETED'

    @classmethod
    def from_payload(cls, payload: Dict[str, Any]) -> 'ProjectUpdate':
        """Build from the `onUpdateProject` GraphQL payload"""
        details = _parse_details(payload.get('detailsJson'))
        return cls(
            project_id=payload['projectId'],
            item_id=payload['itemId'],
            item_type=ProjectItemType(payload.get('itemType')),
            change_type=ChangeType(payload.get('changeType')),
            details=details,
            raw_item_type=payload.get('itemType'),
        )


def _parse_details(details_json: Optional[str]) -> Dict[str, Any]:
    if not details_json:
        return {}
    try:
        details = json.loads(details_json)
    except (TypeError, ValueError):
        logger.warning('Could not parse project update details: %r', details_json)
        return {}
    if not isinstance(details, dict):
        return {}

    for key in _DATE_FIELDS:
        value = details.get(key)
        if isinstance(value, str):
            try:
                details[key] = datetime.fromisoformat(value.replace('Z', '+00:00'))
            except ValueError:
                pass
    return details
