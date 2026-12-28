"""AppsFlyer Aggregate: manifest.yaml (mang tu Connector Builder) + bo qua tung app, append + dedup, bang trang thai."""
import copy
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, List, Mapping, Optional, Tuple

import yaml
from airbyte_cdk.models import (
    AirbyteCatalog, AirbyteMessage, AirbyteRecordMessage, AirbyteStateBlob, AirbyteStateMessage, AirbyteStateStats,
    AirbyteStateType, AirbyteStream, AirbyteStreamState, AirbyteStreamStatus, ConfiguredAirbyteCatalog,
    ConnectorSpecification, StreamDescriptor, SyncMode, Type,
)
from airbyte_cdk.sources.declarative.concurrent_declarative_source import ConcurrentDeclarativeSource
from airbyte_cdk.sources.source import Source
from airbyte_cdk.utils.stream_status_utils import as_airbyte_message

from .apps import AppListError, resolve_apps
from .components import SKIPPED

logger = logging.getLogger("airbyte")
BASE = Path(__file__).parent
URL_BASE = os.environ.get("AF_URL_BASE", "https://hq1.appsflyer.com")  # chi doi khi test voi server gia
CURSOR = "synced_at"
# Aggregate va Master chay o 2 connection khac gio: moi ben mot bang trang thai, khong ghi chung bang
STATUS_STREAMS = {
    "app_sync_status": ("partners_by_date", "geo_by_date"),
    "master_app_sync_status": ("master_ua_retention", "master_activity"),
}
STATUS_SCHEMA = {
    "$schema": "http://json-schema.org/schema#", "type": "object", "additionalProperties": True,
    "properties": {
        "app_id": {"type": ["string", "null"]}, "report": {"type": ["string", "null"]},
        "status": {"type": ["string", "null"]}, "error": {"type": ["string", "null"]},
        "records": {"type": ["integer", "null"]}, CURSOR: {"type": ["string", "null"], "format": "date-time"},
    },
}


def load_manifest() -> dict:
    manifest = yaml.safe_load((BASE / "manifest.yaml").read_text(encoding="utf-8"))
    for stream in manifest["streams"]:
        requester = stream["retriever"]["requester"]
        requester["url"] = requester["url"].replace("https://hq1.appsflyer.com", URL_BASE)
        backoff = os.environ.get("AF_RETRY_WAIT_SEC")  # chi dung khi test
        if backoff:
            requester["error_handler"]["backoff_strategies"][0]["backoff_time_in_seconds"] = float(backoff)
    return manifest


class SourceAppsflyerAggregate(Source):
    def _inner(self, config: Optional[Mapping[str, Any]], catalog: Optional[ConfiguredAirbyteCatalog] = None) -> ConcurrentDeclarativeSource:
        return ConcurrentDeclarativeSource(catalog=catalog, config=config, state=[], source_config=load_manifest())

    def spec(self, _logger: logging.Logger) -> ConnectorSpecification:
        return self._inner(None).spec(_logger)

    def check(self, _logger: logging.Logger, config: Mapping[str, Any]):
        from airbyte_cdk.models import AirbyteConnectionStatus, Status

        ok, error = self._check(config)
        return AirbyteConnectionStatus(status=Status.SUCCEEDED if ok else Status.FAILED, message=error)

    def _check(self, config: Mapping[str, Any]) -> Tuple[bool, Optional[str]]:
        # Khong goi bao cao nao: them app moi khong bi chan vi "Limit reached"
        try:
            resolve_apps(config, retry=False)
        except AppListError as e:
            return False, str(e)
        return True, None

    def discover(self, _logger: logging.Logger, config: Mapping[str, Any]) -> AirbyteCatalog:
        inner_config = {**config, "app_ids": ["-"]}
        catalog = self._inner(inner_config).discover(_logger, inner_config)
        for s in catalog.streams:
            s.json_schema["properties"][CURSOR] = {"type": ["string", "null"], "format": "date-time"}
        for name in STATUS_STREAMS:
            catalog.streams.append(AirbyteStream(
                name=name, json_schema=copy.deepcopy(STATUS_SCHEMA), supported_sync_modes=[],
                source_defined_primary_key=[["app_id"], ["report"], [CURSOR]],
            ))
        for s in catalog.streams:
            s.supported_sync_modes = [SyncMode.full_refresh, SyncMode.incremental]
            s.source_defined_cursor, s.default_cursor_field, s.is_resumable = True, [CURSOR], False
        return catalog

    def read(self, _logger, config, catalog, state=None) -> Iterator[AirbyteMessage]:
        SKIPPED.clear()
        synced_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        inner_catalog = copy.deepcopy(catalog)
        inner_catalog.streams = [s for s in inner_catalog.streams if s.stream.name not in STATUS_STREAMS]
        reports = [s.stream.name for s in inner_catalog.streams]
        for s in inner_catalog.streams:
            s.sync_mode = SyncMode.full_refresh
        apps, left_out = resolve_apps(config)
        config = {**config, "app_ids": apps}
        counts: dict = {}
        if reports:
            for msg in self._inner(config, inner_catalog).read(_logger, config, inner_catalog, []):
                if msg.type == Type.STATE:
                    continue  # state rieng o duoi
                if msg.type == Type.RECORD:
                    msg.record.data[CURSOR] = synced_at
                    key = (msg.record.data.get("app_id") or msg.record.data.get("App ID"), msg.record.stream)
                    counts[key] = counts.get(key, 0) + 1
                status = msg.trace.stream_status if msg.type == Type.TRACE and msg.trace.stream_status else None
                if status and status.status == AirbyteStreamStatus.COMPLETE:
                    name = status.stream_descriptor.name
                    yield self._state(name, synced_at, sum(n for (_, r), n in counts.items() if r == name))
                yield msg
        for (app_id, report), error in SKIPPED.items():
            _logger.warning(f"THIEU DU LIEU: app {app_id}, bao cao {report}, {error}")
        for configured in catalog.streams:
            name = configured.stream.name
            if name not in STATUS_STREAMS:
                continue
            yield as_airbyte_message(configured.stream, AirbyteStreamStatus.STARTED)
            yield as_airbyte_message(configured.stream, AirbyteStreamStatus.RUNNING)
            rows = [(app_id, "app_list", status, reason, 0) for app_id, status, reason in left_out]
            for report in (r for r in reports if r in STATUS_STREAMS[name]):
                for app_id in apps:
                    error = SKIPPED.get((app_id, report))
                    rows.append((app_id, report, "skipped" if error else "ok", error, counts.get((app_id, report), 0)))
            for row in rows:
                yield self._status_record(name, *row, synced_at)
            yield self._state(name, synced_at, len(rows))
            yield as_airbyte_message(configured.stream, AirbyteStreamStatus.COMPLETE)

    @staticmethod
    def _status_record(stream: str, app_id: str, report: str, status: str, error: Optional[str], records: int, synced_at: str) -> AirbyteMessage:
        data = {"app_id": app_id, "report": report, "status": status, "error": error, "records": records, CURSOR: synced_at}
        return AirbyteMessage(type=Type.RECORD, record=AirbyteRecordMessage(
            stream=stream, data=data, emitted_at=int(datetime.now().timestamp() * 1000)))

    @staticmethod
    def _state(name: str, synced_at: str, n: int) -> AirbyteMessage:
        return AirbyteMessage(type=Type.STATE, state=AirbyteStateMessage(
            type=AirbyteStateType.STREAM, sourceStats=AirbyteStateStats(recordCount=float(n)),
            stream=AirbyteStreamState(stream_descriptor=StreamDescriptor(name=name), stream_state=AirbyteStateBlob({CURSOR: synced_at}))))
