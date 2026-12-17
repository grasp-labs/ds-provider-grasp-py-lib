"""
**File:** ``05_dataset_file_delete.py``
**Region:** ``examples/05_dataset_file_delete``

Example 05: Delete a file with GraspFileDataset via the Grasp File API.

This example demonstrates how to:
- Create a Grasp File dataset
- Delete a file (metadata and stored content) by id

Deleting is idempotent: a file that is already gone (404) counts as deleted.
"""

from __future__ import annotations

import logging
import uuid

from ds_common_logger_py_lib import Logger
from ds_protocol_http_py_lib import HttpLinkedService, HttpLinkedServiceSettings
from ds_protocol_http_py_lib.enums import AuthType

from ds_provider_grasp_py_lib.dataset.file import (
    DeleteSettings,
    GraspFileDataset,
    GraspFileDatasetSettings,
)

Logger.configure(
    level=logging.DEBUG,
    logger_levels={
        "ds.provider": logging.DEBUG,
        "ds.resource": logging.DEBUG,
    },
)
logger = Logger.get_logger(__name__)


def main() -> None:
    """Main function demonstrating Grasp File dataset delete operation."""
    dataset = GraspFileDataset(
        id=uuid.uuid4(),
        name="file-dataset",
        version="1.0.0",
        linked_service=HttpLinkedService(
            id=uuid.uuid4(),
            name="http-linked-service",
            version="1.0.0",
            settings=HttpLinkedServiceSettings(
                host=None,
                auth_type=AuthType.NO_AUTH,
                headers={
                    "Cookie": "access_token=<ACCESS_TOKEN>",
                },
            ),
        ),
        settings=GraspFileDatasetSettings(
            url="https://dev.aic-project.com/api/file/file/",
            delete=DeleteSettings(id="<FILE_ID>"),
        ),
    )
    dataset.linked_service.connect()
    dataset.delete()
    logger.info("Successfully performed delete operation")


if __name__ == "__main__":
    main()
