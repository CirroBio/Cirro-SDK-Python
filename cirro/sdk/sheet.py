from typing import Callable, Dict, List, Optional, TYPE_CHECKING, Union

if TYPE_CHECKING:
    from pandas import DataFrame

from cirro_api_client.v1.models import ColumnDef, RowInsert, RowInsertValues, RowKey, RowKeyValues, RowUpdate, \
    RowUpdateValues, Sheet, SheetDataRequest, SheetDataUpdateResponse, SheetDetail, SheetJob, SheetQueryResponse, \
    SheetSort, SheetType, SqlSortOrder, Status, TableSheetInput, Tag, ViewSheetInput
from cirro_api_client.v1.types import UNSET, Unset

from cirro.cirro_client import CirroApi
from cirro.sdk.asset import DataPortalAssets, DataPortalAsset
from cirro.sdk.exceptions import DataPortalAssetNotFound, DataPortalInputError

# The API limits the size of a response rather than its row count, so a page
# much wider than this can come back as a 502.
ROWS_PER_PAGE = 1000

# Columns the platform maintains on every sheet (e.g., sys_created_at)
SYSTEM_COLUMN_PREFIX = "sys_"


def query_to_dataframe(fetch_page: Callable[[int, int], SheetQueryResponse],
                       max_rows: int = None) -> 'DataFrame':
    """
    Page a sheet query into a Pandas DataFrame.

    Args:
        fetch_page: Called with (limit, page), returns one page of results
        max_rows (int): Stop after this many rows; reads everything if omitted

    Returns:
        `pandas.DataFrame`
    """
    import pandas

    # Held constant across requests: the API pages by number, so a page size
    # that changed mid-read would skip or repeat rows.
    page_size = ROWS_PER_PAGE if max_rows is None else min(ROWS_PER_PAGE, max_rows)
    rows = []
    columns = []
    page = 1

    while max_rows is None or len(rows) < max_rows:
        results = fetch_page(page_size, page)
        columns = results.columns
        if not results.rows:
            break

        rows.extend(results.rows)
        if len(rows) >= results.total_row_count:
            break
        page += 1

    return pandas.DataFrame(
        rows if max_rows is None else rows[:max_rows],
        columns=[column.name for column in columns]
    )


class DataPortalSheet(DataPortalAsset):
    """
    Sheets are tables of structured data held alongside a project, either a
    TABLE holding rows directly or a VIEW materialized from a query.
    """

    def __init__(self, sheet: Union[Sheet, SheetDetail], client: CirroApi):
        """
        Instantiate by listing the sheets in a project

        ```python
        from cirro import DataPortal
        portal = DataPortal()
        project = portal.get_project_by_name("Project Name")
        sheets = project.list_sheets()
        ```
        """
        self._data = sheet
        self._client = client

    def _get_detail(self) -> SheetDetail:
        if not isinstance(self._data, SheetDetail):
            self._data = self._client.sheets.get(project_id=self.project_id, sheet_id=self.id)
        return self._data

    def _rows_affected(self, response: Optional[SheetDataUpdateResponse]) -> int:
        if response is None:
            raise DataPortalAssetNotFound(f'Sheet with ID {self.id} not found')
        return response.rows_affected

    @property
    def id(self) -> str:
        """Unique identifier"""
        return self._data.id

    @property
    def name(self) -> str:
        """Editable name for the sheet"""
        return self._data.name

    @property
    def description(self) -> str:
        """Longer description of the sheet"""
        return self._data.description

    @property
    def project_id(self) -> str:
        """ID of the project which contains the sheet"""
        return self._data.project_id

    @property
    def sheet_type(self) -> SheetType:
        """Whether the sheet is a TABLE or a VIEW"""
        return self._data.sheet_type

    @property
    def status(self) -> Status:
        """Status of the sheet"""
        return self._data.status

    @property
    def total_row_count(self) -> Optional[int]:
        """
        Number of rows the sheet holds, or `None` for a virtual view whose rows
        are computed on read rather than stored.
        """
        count = self._data.total_row_count
        return None if isinstance(count, Unset) else count

    @property
    def virtual(self) -> bool:
        """Whether a VIEW is computed on read rather than materialized"""
        return self._data.virtual

    @property
    def namespace_name(self) -> str:
        """Namespace containing the sheet's underlying table"""
        return self._data.namespace_name

    @property
    def table_name(self) -> str:
        """Name of the sheet's underlying table"""
        return self._data.table_name

    @property
    def columns(self) -> List[ColumnDef]:
        """
        Column definitions for the sheet, or `None` for a VIEW.

        Fetches the sheet's full detail on first access.
        """
        return self._get_detail().columns

    def __str__(self):
        return '\n'.join([
            f"{i.replace('_', ' ').title()}: {self.__getattribute__(i)}"
            for i in ['name', 'id', 'description', 'sheet_type', 'total_row_count']
        ])

    def to_dataframe(self,
                     max_rows: int = None,
                     order_by: str = None,
                     order: SqlSortOrder = None,
                     include_system_columns: bool = False) -> 'DataFrame':
        """
        Read the sheet's rows into a Pandas DataFrame.

        Pages through the whole sheet, or stops early at `max_rows` if one is
        given. The frame is indexed by `_row_id`, which identifies each row for
        `update_rows` and `delete_rows`.

        Args:
            max_rows (int): Stop after this many rows; reads the whole sheet
                if omitted
            order_by (str): Column to sort by
            order (SqlSortOrder): Sort direction
            include_system_columns (bool): Keep the columns the platform
                maintains on every row (e.g., `sys_created_at`), which are
                left out by default

        Returns:
            `pandas.DataFrame` indexed by `_row_id`
        """
        sort = SheetSort(order_by=order_by if order_by is not None else UNSET,
                         order=order if order is not None else UNSET)
        df = query_to_dataframe(
            lambda limit, page: self._client.sheets.query_data(
                project_id=self.project_id,
                sheet_id=self.id,
                request=SheetDataRequest(limit=limit, page=page, sort=sort)
            ),
            max_rows=max_rows
        ).set_index("_row_id")
        if not include_system_columns:
            df = df.loc[:, ~df.columns.str.startswith(SYSTEM_COLUMN_PREFIX)]
        return df

    def insert_rows(self, rows: List[dict]) -> int:
        """
        Add rows to the sheet.

        Args:
            rows (List[dict]): Each row as a mapping of column name to value.
                Columns left out are null.

        Returns:
            Number of rows inserted

        Example:
        ```python
        sheet.insert_rows([{"icd_code": "G65"}, {"icd_code": "A01"}])
        ```
        """
        if not rows:
            raise DataPortalInputError("Must provide at least one row to insert")

        response = self._client.sheets.insert_rows(
            project_id=self.project_id,
            sheet_id=self.id,
            rows=[RowInsert(values=RowInsertValues.from_dict(row)) for row in rows]
        )
        return self._rows_affected(response)

    def update_rows(self, rows: Dict[int, dict]) -> int:
        """
        Modify rows in the sheet, keyed by `_row_id`.

        Only the columns named in each mapping are written; the rest of the row
        is left alone.

        Args:
            rows (Dict[int, dict]): `_row_id` mapped to the column values to set

        Returns:
            Number of rows updated

        Example:
        ```python
        sheet.update_rows({42: {"icd_code": "G65"}})
        ```
        """
        if not rows:
            raise DataPortalInputError("Must provide at least one row to update")

        response = self._client.sheets.update_rows(
            project_id=self.project_id,
            sheet_id=self.id,
            rows=[
                RowUpdate(row_id=row_id, values=RowUpdateValues.from_dict(values))
                for row_id, values in rows.items()
            ]
        )
        return self._rows_affected(response)

    def delete_rows(self, row_ids: List[int]) -> int:
        """
        Remove rows from the sheet, identified by `_row_id`.

        Args:
            row_ids (List[int]): `_row_id` of each row to remove (at most 10,000)

        Returns:
            Number of rows deleted
        """
        if not row_ids:
            raise DataPortalInputError("Must provide at least one row ID to delete")

        response = self._client.sheets.delete_rows(
            project_id=self.project_id,
            sheet_id=self.id,
            row_ids=row_ids
        )
        return self._rows_affected(response)

    def delete_rows_by_key(self, columns: List[str], keys: List[dict]) -> int:
        """
        Remove every row whose values in the key columns equal one of the keys.

        One key can match any number of rows. Key values can't be null, so rows
        whose key cell is empty are only deleted by `_row_id`, with `delete_rows`.
        Values are converted to the column's type first, so on an integer column
        a key of `1.7` matches `2`.

        Args:
            columns (List[str]): Names of the key columns (at most 10, no repeats)
            keys (List[dict]): Each key as a mapping of column name to value,
                for exactly the key columns (at most 10,000)

        Returns:
            Number of rows deleted

        Example:
        ```python
        sheet.delete_rows_by_key(["icd_code"], [{"icd_code": "G65"}, {"icd_code": "A01"}])
        ```
        """
        if not columns or not keys:
            raise DataPortalInputError("Must provide at least one key column and one key to delete")

        response = self._client.sheets.delete_rows_by_key(
            project_id=self.project_id,
            sheet_id=self.id,
            columns=columns,
            keys=[RowKey(values=RowKeyValues.from_dict(key)) for key in keys]
        )
        return self._rows_affected(response)

    def update(self,
               name: str = None,
               description: str = None,
               tags: List[Tag] = None) -> None:
        """
        Rename or re-describe the sheet.

        The API takes the sheet's full target state rather than a patch, so
        this reads the current state and sends it back with the given fields
        changed. Column and view-definition changes are schema migrations --
        make those through `cirro.sheets.update`, which reports the SQL it
        would run.

        Args:
            name (str): New name for the sheet
            description (str): New description
            tags (List[Tag]): Tags to set, replacing the current ones
        """
        detail = self._get_detail()
        shared = {
            "sheet_type": detail.sheet_type.value,
            "name": self.name if name is None else name,
            "namespace_name": detail.namespace_name,
            "table_name": detail.table_name,
            "description": self.description if description is None else description,
            "tags": detail.tags if tags is None else tags
        }

        if detail.sheet_type == SheetType.VIEW:
            target = ViewSheetInput(view_definition=detail.view_definition, **shared)
        else:
            target = TableSheetInput(
                sheet_creation_mode=detail.sheet_creation_mode,
                columns=detail.columns,
                schema_version_id=detail.schema_version_id,
                **shared
            )

        response = self._client.sheets.update(
            project_id=self.project_id,
            sheet_id=self.id,
            sheet=target
        )
        # Keep the object in step with the rename, rather than reporting the old name
        if not isinstance(response.sheet, Unset):
            self._data = response.sheet

    def delete(self) -> None:
        """
        Delete the sheet, along with the rows it holds.
        """
        self._client.sheets.delete(project_id=self.project_id, sheet_id=self.id)

    def refresh(self) -> Optional[str]:
        """
        Re-materialize a VIEW sheet from its query.

        Returns:
            ID of the refresh job, to follow with `get_job`, or `None` for a
            virtual view, which has no job.

        Raises:
            DataPortalInputError: if the sheet is a TABLE rather than a VIEW.
        """
        if self.sheet_type != SheetType.VIEW:
            raise DataPortalInputError(f"Only VIEW sheets can be refreshed, '{self.name}' is a {self.sheet_type}")

        return self._client.sheets.refresh_view(project_id=self.project_id, sheet_id=self.id).id

    def list_jobs(self) -> List[SheetJob]:
        """
        List the jobs run against the sheet, such as ingests and view
        materializations.

        Returns:
            `List[cirro_api_client.v1.models.SheetJob]`
        """
        return self._client.sheets.list_jobs(project_id=self.project_id, sheet_id=self.id)

    def get_job(self, job_id: str) -> SheetJob:
        """
        Get one of the sheet's jobs, such as the one `refresh` returned.

        Args:
            job_id (str): ID of the job

        Returns:
            `cirro_api_client.v1.models.SheetJob`

        Raises:
            DataPortalAssetNotFound: if the sheet has no job with this ID.
        """
        job = self._client.sheets.get_job(project_id=self.project_id, sheet_id=self.id, job_id=job_id)
        if job is None:
            raise DataPortalAssetNotFound(f'Job with ID {job_id} not found')
        return job


class DataPortalSheets(DataPortalAssets[DataPortalSheet]):
    """Collection of DataPortalSheet objects."""
    asset_name = "sheet"
