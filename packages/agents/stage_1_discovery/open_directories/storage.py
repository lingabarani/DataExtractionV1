"""Dedicated raw storage layer strictly isolated to the Open Directories channel."""

from __future__ import annotations

from pathlib import Path

from packages.agents.stage_1_discovery.base_connector import SourceChannel
from packages.agents.stage_1_discovery.raw_storage import ChannelRawPersistence
from packages.integrations.minio import ObjectStorageClient


class OpenDirectoryRawStore(ChannelRawPersistence):
    """Stores immutable Open Directory payloads strictly inside data/raw/open_directories."""

    def __init__(
        self,
        *,
        raw_root: Path | None = None,
        object_store: ObjectStorageClient | None = None,
        mirror_to_object_store: bool = False,
    ) -> None:
        super().__init__(
            channel=SourceChannel.OPEN_DIRECTORY,
            channel_folder_name="open_directories",
            raw_root=raw_root,
            object_store=object_store,
            mirror_to_object_store=mirror_to_object_store,
        )
