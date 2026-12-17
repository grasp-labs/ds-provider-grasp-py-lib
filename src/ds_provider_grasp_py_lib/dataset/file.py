"""
**File:** ``file.py``
**Region:** ``ds_provider_grasp_py_lib/dataset/file``

Grasp File Dataset

This module implements a generic GRASP file dataset.
The dataset can read and create files via grasp API.
"""

import io
from dataclasses import dataclass, field
from typing import Any, Generic, NoReturn, TypeVar

import pandas as pd
from ds_common_logger_py_lib import Logger
from ds_protocol_http_py_lib.linked_service.http import HttpLinkedService
from ds_resource_plugin_py_lib.common.resource.dataset import (
    DatasetSettings,
    TabularDataset,
)
from ds_resource_plugin_py_lib.common.resource.dataset.errors import CreateError, DeleteError
from ds_resource_plugin_py_lib.common.resource.errors import ResourceException
from ds_resource_plugin_py_lib.common.resource.linked_service.errors import AuthorizationError
from ds_resource_plugin_py_lib.common.serde.deserialize import PandasDeserializer
from ds_resource_plugin_py_lib.common.serde.serialize import PandasSerializer

from ..enums import ResourceType

logger = Logger.get_logger(__name__, package=True)


@dataclass(kw_only=True)
class CreateSettings:
    """
    Settings for create operations.
    """

    acl: dict[str, Any] | None = field(default_factory=dict)
    description: str | None = None
    file_path: str | None = None
    metadata: dict[str, Any] | None = field(default_factory=dict)
    status: str | None = field(default="active")
    tags: dict[str, Any] | None = field(default_factory=dict)
    version: str | None = field(default="1.0.0")

    content: io.BytesIO | None = field(default=None)
    """File content to be uploaded.

    Optional. When omitted, ``dataset.input`` is serialized with the dataset's
    ``serializer`` and uploaded, so the file record and its content are created
    in a single ``create()`` call. Note that ``PandasSerializer`` rounds floats
    to 2 decimals for CSV/Excel unless ``float_format`` is set in its kwargs.
    """


@dataclass(kw_only=True)
class ReadSettings:
    """
    Settings for read operations.
    """

    download_file: bool = True
    limit: int = 500
    offset: int = 0
    order_by: str | None = None
    tags: dict[str, str] | None = field(default_factory=dict)
    meta: dict[str, str] | None = field(default_factory=dict)
    id: str | None = None
    file_path: str | None = None
    created_at_gte: str | None = None
    modified_at_gte: str | None = None
    created_at_lte: str | None = None
    modified_at_lte: str | None = None
    status: str | None = None


@dataclass(kw_only=True)
class DeleteSettings:
    """
    Settings for delete operations.
    """

    id: str | None = None
    """ID of the file to delete (metadata and stored content). Required."""


@dataclass(kw_only=True)
class GraspFileDatasetSettings(DatasetSettings):
    """Settings for Grasp file dataset operations."""

    url: str | None = field(default="https://grasp-daas.com/api/file-dev/v2/file/")
    create: CreateSettings = field(default_factory=CreateSettings)
    read: ReadSettings = field(default_factory=ReadSettings)
    delete: DeleteSettings = field(default_factory=DeleteSettings)


GraspFileDatasetSettingsType = TypeVar(
    "GraspFileDatasetSettingsType",
    bound=GraspFileDatasetSettings,
)
HttpLinkedServiceType = TypeVar(
    "HttpLinkedServiceType",
    bound=HttpLinkedService[Any],
)


@dataclass(kw_only=True)
class GraspFileDataset(
    TabularDataset[
        HttpLinkedServiceType,
        GraspFileDatasetSettingsType,
        PandasSerializer,
        PandasDeserializer,
    ],
    Generic[HttpLinkedServiceType, GraspFileDatasetSettingsType],
):
    linked_service: HttpLinkedServiceType
    settings: GraspFileDatasetSettingsType

    @property
    def type(self) -> ResourceType:
        return ResourceType.DATASET_FILE

    def _details(self, **extra: Any) -> dict[str, Any]:
        return {
            "type": self.type.value,
            "settings": self.settings.serialize(),
            **extra,
        }

    def _base_url(self) -> str:
        if not self.settings.url:
            raise ValueError("File dataset settings.url is required")
        return self.settings.url.rstrip("/") + "/"

    def _read_params(self) -> dict[str, Any]:
        """Build query parameters for file listing from read settings."""
        read = self.settings.read
        params: dict[str, Any] = {}

        for key in (
            "limit",
            "offset",
            "order_by",
            "id",
            "file_path",
            "created_at_gte",
            "modified_at_gte",
            "created_at_lte",
            "modified_at_lte",
            "status",
        ):
            value = getattr(read, key)
            if value is not None:
                params[key] = value

        for key, value in (read.tags or {}).items():
            params[f"tag.{key}"] = value

        for key, value in (read.meta or {}).items():
            params[f"meta.{key}"] = value

        return params

    def create(self) -> None:
        """
        Write the content of the dataset to the file.
        :return: None
        """
        content = self._resolve_content()
        metadata = self._create_metadata()
        try:
            data = self._upload_file_content(metadata, content)
        except ResourceException:
            # Only roll back when the upload request itself failed. A non-HTTP
            # failure (e.g. an unparsable response body) may mean the content landed.
            self._rollback_metadata(metadata)
            raise
        self.output = pd.DataFrame(data)

    def read(self) -> None:
        """
        Read the file from the file_uri.
        :return: None
        """
        base_url = self._base_url()
        logger.debug(f"Reading files from {base_url}")

        response = self.linked_service.connection.request(
            method="GET",
            url=base_url,
            headers=self.linked_service.settings.headers,
            params=self._read_params(),
        )

        files = response.json()["data"]
        if self.settings.read.download_file:
            for file in files:
                file_id = file["id"]
                url = f"{base_url}{file_id}/content/"
                try:
                    response = self.linked_service.connection.request(
                        method="GET",
                        url=url,
                        headers=self.linked_service.settings.headers,
                    )
                except ResourceException as exc:
                    if exc.status_code == 404:
                        file.update({"content": b""})
                        continue
                file.update({"content": response.content})

            self.output = pd.DataFrame(files)
        else:
            self.output = pd.DataFrame(files)

    def update(self) -> NoReturn:
        raise AuthorizationError(
            message="You are not authorized to update a Grasp File dataset",
            status_code=403,
            details={
                "type": self.type.value,
                "settings": self.settings.serialize(),
            },
        )

    def upsert(self) -> NoReturn:
        raise AuthorizationError(
            message="You are not authorized to upsert a Grasp File dataset",
            status_code=403,
            details={
                "type": self.type.value,
                "settings": self.settings.serialize(),
            },
        )

    def delete(self) -> None:
        """
        Delete the file (metadata and stored content) given by ``settings.delete.id``.

        Idempotent: a file that is already gone (404) is treated as deleted.
        :return: None
        """
        file_id = self.settings.delete.id
        if not file_id:
            raise DeleteError(
                message="settings.delete.id is required",
                status_code=400,
                details=self._details(),
            )
        self._delete_file(file_id)

    def _delete_file(self, file_id: str) -> None:
        """DELETE /file/{id}/; 404 means already deleted."""
        try:
            self.linked_service.connection.request(
                method="DELETE",
                url=f"{self._base_url()}{file_id}/",
                headers=dict(self.linked_service.settings.headers or {}),
            )
        except ResourceException as exc:
            if exc.status_code != 404:
                raise

    def purge(self) -> NoReturn:
        raise AuthorizationError(
            message="You are not authorized to purge a Grasp File dataset",
            status_code=403,
            details={
                "type": self.type.value,
                "settings": self.settings.serialize(),
            },
        )

    def list(self) -> NoReturn:
        raise AuthorizationError(
            message="You are not authorized to list a Grasp File dataset",
            status_code=403,
            details={
                "type": self.type.value,
                "settings": self.settings.serialize(),
            },
        )

    def rename(self) -> NoReturn:
        raise AuthorizationError(
            message="You are not authorized to rename a Grasp File dataset",
            status_code=403,
            details={
                "type": self.type.value,
                "settings": self.settings.serialize(),
            },
        )

    def close(self) -> None:
        """Close the dataset."""
        self.linked_service.close()

    def _create_metadata(self) -> dict[str, Any]:
        """
        Create the metadata for the file.
        :return: Dict
        """
        json: dict[str, Any] = {
            "acl": self.settings.create.acl,
            "description": self.settings.create.description,
            "file_path": self.settings.create.file_path,
            "metadata": self.settings.create.metadata,
            "status": self.settings.create.status,
            "tags": self.settings.create.tags,
            "version": self.settings.create.version,
            # Hidden from reads until the content PUT lands; the server purges
            # it after 24 h if the content never arrives.
            "pending": True,
        }
        base_url = self._base_url()
        logger.info(f"Creating file metadata: {json}")
        response = self.linked_service.connection.request(
            method="POST",
            url=base_url,
            headers=self.linked_service.settings.headers,
            json=json,
        )
        data: dict[str, Any] = response.json()
        logger.info(f"File metadata created: {data}")
        return data

    def _rollback_metadata(self, metadata: dict[str, Any]) -> None:
        """
        Best-effort removal of a file record whose content upload failed.

        The API needs two calls (POST record, PUT content), so create() is made
        atomic by compensation: on upload failure the record is deleted so a
        retry with the same file_path/version does not hit 409 Conflict.
        Rollback errors are logged and swallowed; the original error is re-raised.
        """
        file_id = metadata.get("id")
        if not file_id:
            return
        try:
            self._delete_file(file_id)
            logger.info(f"Rolled back file record {file_id} after failed content upload")
        except Exception as exc:
            logger.error(
                f"Failed to roll back file record {file_id}: {exc}. It stays pending and blocks its "
                f"file_path/version (409) until the server purges it (~24h); delete it manually to retry sooner."
            )

    def _resolve_content(self) -> io.BytesIO:
        """
        Resolve the content to upload.

        Uses ``settings.create.content`` when set, otherwise serializes
        ``self.input`` with ``self.serializer``. Resolved before any API call
        so a failure here does not leave an empty file record behind.
        """
        if self.settings.create.content is not None:
            self.settings.create.content.seek(0)
            return self.settings.create.content

        if self.input is None or not self.serializer:
            raise CreateError(
                message="Provide settings.create.content, or both dataset input and a serializer",
                status_code=400,
                details=self._details(),
            )

        try:
            value = self.serializer(self.input)
        except Exception as exc:
            raise CreateError(
                message=f"Failed to serialize dataset input: {exc}",
                status_code=400,
                details=self._details(),
            ) from exc
        if isinstance(value, str):
            value = value.encode("utf-8")
        elif not isinstance(value, bytes | bytearray):
            raise CreateError(
                message=f"Serializer returned unsupported type {type(value).__name__}; expected str or bytes",
                status_code=400,
                details=self._details(),
            )
        return io.BytesIO(bytes(value))

    def _upload_file_content(self, metadata: dict[str, Any], content: io.BytesIO) -> dict[str, Any]:
        """
        Upload the file content to the file.
        :return: Dict
        """
        # Copy: never mutate the linked service's shared headers.
        headers = dict(self.linked_service.settings.headers or {})
        headers.update(
            {
                "Content-Type": "application/octet-stream",
                "accept": "*/*",
            }
        )
        base_url = self._base_url()
        url = f"{base_url}{metadata['id']}/content/"

        response = self.linked_service.connection.request(
            method="PUT",
            url=url,
            headers=headers,
            data=content,
        )
        data: dict[str, Any] = response.json()
        return data
