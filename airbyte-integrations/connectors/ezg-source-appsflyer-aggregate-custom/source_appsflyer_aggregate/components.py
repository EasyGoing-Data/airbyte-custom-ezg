"""Bo qua rieng app bi loi thay vi lam hong ca luot dong bo."""
import re
from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional, Union

import requests
from airbyte_cdk.models import FailureType
from airbyte_cdk.sources.declarative.requesters.error_handlers import DefaultErrorHandler
from airbyte_cdk.sources.streams.http.error_handlers import ErrorResolution, ResponseAction

# (app_id, bao cao) -> loi cuoi cung; source.py doc de ghi stream app_sync_status
SKIPPED: Dict[tuple, str] = {}
MAX_CONSECUTIVE_SKIPS = 3
URL_RE = re.compile(r"/app/([^/]+)/(\w+)_report/")
MASTER_RE = re.compile(r"/master-agg-data/v4/app/([^/?]+)\?")


def app_and_report(url: str) -> Optional[tuple]:
    if m := URL_RE.search(url):
        return m.groups()
    if m := MASTER_RE.search(url):  # 2 bao cao Master chung duong dan, chi khac kpis
        return m.group(1), "master_activity" if "activity_sessions" in url else "master_ua_retention"
    return None


@dataclass
class SkipAppErrorHandler(DefaultErrorHandler):
    """Het luot thu ma van loi: bo qua app do. Loi lien tiep nhieu app: dung han (AF hong hoac bi chan toan bo)."""

    def __post_init__(self, parameters: Mapping[str, Any]) -> None:
        super().__post_init__(parameters)
        self._attempts: Dict[str, int] = {}
        self._consecutive: List[str] = []

    def interpret_response(self, response_or_exception: Optional[Union[requests.Response, Exception]]) -> ErrorResolution:
        resolution = super().interpret_response(response_or_exception)
        url = getattr(getattr(response_or_exception, "request", None), "url", None) or ""
        match = app_and_report(url)
        if resolution.response_action == ResponseAction.SUCCESS:
            self._consecutive.clear()
            return resolution
        if not match or resolution.response_action not in (ResponseAction.RETRY, ResponseAction.RATE_LIMITED):
            return resolution
        self._attempts[url] = self._attempts.get(url, 0) + 1
        if self._attempts[url] <= (self.max_retries or 0):
            # RATE_LIMITED cung dua ve RETRY de dung chung thoi gian cho
            return ErrorResolution(ResponseAction.RETRY, resolution.failure_type, resolution.error_message)

        app_id, report = match
        # Chi doc noi dung khi da la loi: doc noi dung cua response 200 lam CSV ra 0 dong
        if isinstance(response_or_exception, requests.Response):
            error = f"HTTP {response_or_exception.status_code}: {response_or_exception.text[:200]}"
        else:
            error = f"{type(response_or_exception).__name__}"
        SKIPPED[(app_id, report)] = error
        if app_id not in self._consecutive:  # Master goi nhieu khoang ngay cho 1 app: chi dem 1 lan
            self._consecutive.append(app_id)
        if len(self._consecutive) >= MAX_CONSECUTIVE_SKIPS:
            return ErrorResolution(
                ResponseAction.FAIL,
                FailureType.transient_error,
                f"{len(self._consecutive)} app lien tiep loi o {report} ({', '.join(self._consecutive)}), dung dong bo. Loi cuoi: {error}",
            )
        return ErrorResolution(ResponseAction.IGNORE, None, f"BO QUA APP {app_id} o {report}: {error}")
