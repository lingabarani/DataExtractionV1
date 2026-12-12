"""Independent Stage 1 monitoring reports isolated per collection channel."""

from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from packages.agents.stage_1_discovery.base_connector import SourceChannel
from packages.database.models import (
    CollectionCheckpoint,
    DeadLetterRecord,
    RawObservation,
    SourceDefinition,
)


@dataclass(frozen=True)
class ChannelMonitoringReport:
    """Isolated health and collection metrics for one Stage 1 channel."""

    channel: str
    registered_sources: int
    enabled_sources: int
    raw_observations_count: int
    checkpoints_running: int
    checkpoints_completed: int
    checkpoints_failed: int
    dead_letter_pending: int


class Stage1MonitoringService:
    """Queries Stage 1 execution metrics without mixing Google Maps and Open Directories."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def get_channel_report(self, channel: str | SourceChannel) -> ChannelMonitoringReport:
        channel_val = channel.value if isinstance(channel, SourceChannel) else str(channel)

        registered_sources = int(
            self._session.scalar(
                select(func.count())
                .select_from(SourceDefinition)
                .where(SourceDefinition.channel == channel_val)
            )
            or 0
        )
        enabled_sources = int(
            self._session.scalar(
                select(func.count())
                .select_from(SourceDefinition)
                .where(
                    SourceDefinition.channel == channel_val,
                    SourceDefinition.enabled.is_(True),
                )
            )
            or 0
        )
        raw_observations_count = int(
            self._session.scalar(
                select(func.count())
                .select_from(RawObservation)
                .where(RawObservation.source_channel == channel_val)
            )
            or 0
        )

        def _cp_count(status_name: str) -> int:
            return int(
                self._session.scalar(
                    select(func.count())
                    .select_from(CollectionCheckpoint)
                    .where(
                        CollectionCheckpoint.source_channel == channel_val,
                        CollectionCheckpoint.status == status_name,
                    )
                )
                or 0
            )

        channel_source_keys = select(SourceDefinition.source_key).where(
            SourceDefinition.channel == channel_val
        )
        dlq_pending = int(
            self._session.scalar(
                select(func.count())
                .select_from(DeadLetterRecord)
                .where(
                    DeadLetterRecord.stage_name == "stage_1_discovery",
                    DeadLetterRecord.source_key.in_(channel_source_keys),
                    DeadLetterRecord.status == "pending",
                )
            )
            or 0
        )

        return ChannelMonitoringReport(
            channel=channel_val,
            registered_sources=registered_sources,
            enabled_sources=enabled_sources,
            raw_observations_count=raw_observations_count,
            checkpoints_running=_cp_count("running"),
            checkpoints_completed=_cp_count("completed"),
            checkpoints_failed=_cp_count("failed"),
            dead_letter_pending=dlq_pending,
        )

    def get_all_channel_reports(self) -> dict[str, ChannelMonitoringReport]:
        """Return separate independent reports keyed by channel."""
        return {
            SourceChannel.GOOGLE_MAPS.value: self.get_channel_report(SourceChannel.GOOGLE_MAPS),
            SourceChannel.OPEN_DIRECTORY.value: self.get_channel_report(
                SourceChannel.OPEN_DIRECTORY
            ),
        }
