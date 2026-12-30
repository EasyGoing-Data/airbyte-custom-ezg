"""
properties.py — Danh sách GA4 property cần kéo.

Danh sách khai tay luôn được dùng. Khi bật auto_discover_properties, connector hỏi thêm Google Analytics Admin API
xem service account đang đọc được property nào rồi gộp vào, nên game mới không cần khai tay.
Lỗi khi dò KHÔNG làm hỏng lượt kéo: ghi cảnh báo và chạy tiếp với danh sách khai tay.
"""
from __future__ import annotations

import json
import logging
from typing import Any, Dict, List, Mapping, Optional

from google.auth.transport.requests import AuthorizedSession
from google.oauth2 import service_account

from .ga4_client import GA4_SCOPES, _run_with_backoff

logger = logging.getLogger("airbyte")

ADMIN_API = "https://analyticsadmin.googleapis.com/v1beta"
TIMEOUT = 60  # giây


class PropertyList:
    """Dùng chung cho mọi stream trong một lượt chạy. Lazy: chỉ gọi mạng khi get() được gọi lần đầu."""

    def __init__(self, credentials_json: str, manual: List[Mapping[str, str]], auto_discover: bool = False, exclude: Optional[List[str]] = None):
        self._credentials_json = credentials_json
        self._manual = [dict(p) for p in manual]
        self._auto = auto_discover
        self._exclude = {str(x).strip() for x in exclude or []}
        self._all: Optional[List[Dict[str, Any]]] = None

    def get(self) -> List[Dict[str, Any]]:
        if self._all is None:
            self._all = self._manual + (self._discover() if self._auto else [])
        return self._all

    def _discover(self) -> List[Dict[str, Any]]:
        known = {str(p["property_id"]) for p in self._manual} | self._exclude
        found: List[Dict[str, Any]] = []
        try:
            session = AuthorizedSession(service_account.Credentials.from_service_account_info(json.loads(self._credentials_json), scopes=GA4_SCOPES))
            summaries = self._pages(session, "accountSummaries", "accountSummaries")
        except Exception as e:
            logger.warning(f"Không dò được danh sách GA4 property, chỉ kéo {len(self._manual)} property khai tay: {e}")
            return []
        for account in summaries:
            for prop in account.get("propertySummaries", []):
                property_id = prop["property"].split("/")[-1]
                if property_id in known:
                    continue
                known.add(property_id)
                name = prop.get("displayName") or property_id
                try:
                    package = _package_name(self._pages(session, f"properties/{property_id}/dataStreams", "dataStreams"))
                except Exception as e:
                    logger.warning(f"Bỏ qua GA4 property {property_id} ({name}): không đọc được data stream: {e}")
                    continue
                if not package:   # property của website, không phải game
                    logger.info(f"Bỏ qua GA4 property {property_id} ({name}): không có app Android / iOS")
                    continue
                # Tên = package chứ không phải displayName: stage dbt lấy _property_name_ làm khoá, đổi tên trên GA sẽ sinh dòng lặp
                found.append({"property_id": property_id, "property_name": package, "package_name": package, "discovered": True})
        logger.info(f"GA4 property tự phát hiện: {len(found)} " + ", ".join(f"{p['property_id']} ({p['package_name']})" for p in found))
        return found

    @staticmethod
    def _pages(session: AuthorizedSession, path: str, key: str) -> List[Dict[str, Any]]:
        items: List[Dict[str, Any]] = []
        token = ""
        while True:
            def call(page_token: str = token) -> Dict[str, Any]:
                r = session.get(f"{ADMIN_API}/{path}", params={"pageSize": 200, **({"pageToken": page_token} if page_token else {})}, timeout=TIMEOUT)
                r.raise_for_status()
                return r.json()
            body = _run_with_backoff(call)
            items += body.get(key, [])
            token = body.get("nextPageToken", "")
            if not token:
                return items


def _package_name(streams: List[Mapping[str, Any]]) -> str:
    """Package Android; chỉ có iOS thì lấy bundle id."""
    android = [s["androidAppStreamData"].get("packageName", "") for s in streams if "androidAppStreamData" in s]
    ios = [s["iosAppStreamData"].get("bundleId", "") for s in streams if "iosAppStreamData" in s]
    return next((x for x in android + ios if x), "")
