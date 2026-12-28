"""Tu lay danh sach app: App list API  giao  apps_info (chi app EZG)  tru  app chua co ten (Pending)  tru  app loai tru."""
import json
import logging
import os
import time
from typing import Any, Dict, List, Mapping, Tuple

import requests

logger = logging.getLogger("airbyte")
AF_URL = os.environ.get("AF_URL_BASE", "https://hq1.appsflyer.com")  # chi doi khi test
BQ_URL = os.environ.get("BQ_URL_BASE", "https://bigquery.googleapis.com")  # chi doi khi test
APPS_INFO_PATH = "/bigquery/v2/projects/easygoing-data/datasets/dim_general/tables/apps_info/data"
RETRY_CODES = {403, 404, 416, 429, 500, 502, 503, 504}
MAX_RETRIES = 2
CALLS_PER_DAY = 120  # han muc AF: khoang ngay tu 3 ngay, tinh ca tai khoan


class AppListError(Exception):
    pass


def _get(url: str, headers: Mapping[str, str], params: Mapping[str, Any], what: str, retry: bool) -> dict:
    wait = float(os.environ.get("AF_RETRY_WAIT_SEC", "75"))
    for attempt in range(MAX_RETRIES + 1):
        try:
            r = requests.get(url, headers=headers, params=params, timeout=60)
            if r.ok:
                return r.json()
            error, can_retry = f"HTTP {r.status_code}: {r.text[:200]}", r.status_code in RETRY_CODES
        except requests.RequestException as e:
            error, can_retry = type(e).__name__, True
        if not (retry and can_retry and attempt < MAX_RETRIES):
            raise AppListError(f"Khong lay duoc {what}. {error}")
        logger.warning(f"{what}: {error}. Cho {wait:.0f} giay roi thu lai.")
        time.sleep(wait)
    raise AssertionError


def account_apps(token: str, retry: bool) -> Dict[str, str]:
    """{app_id: ten} moi app ma token thay, ke ca app cua cong ty khac."""
    apps: Dict[str, str] = {}
    while True:
        # Tu tinh offset, khong di theo links.next: tranh gui token toi dia chi do response quyet dinh
        page = _get(f"{AF_URL}/api/mng/apps", {"Authorization": f"Bearer {token}", "accept": "application/json"},
                    {"limit": 1000, "offset": len(apps)}, "App list API", retry)
        rows = page.get("data") or []
        before = len(apps)
        apps.update({x["id"]: (x.get("attributes") or {}).get("name") or "" for x in rows})
        if len(apps) == before or len(apps) >= (page.get("meta") or {}).get("total_items", 0):
            return apps


def own_apps(service_account: str, retry: bool) -> set:
    """app_id trong apps_info. Doc thang bang, khong tao job nen khoa chi can quyen doc bang."""
    if os.environ.get("BQ_URL_BASE"):
        token = "test"
    else:
        from google.auth.transport.requests import Request
        from google.oauth2.service_account import Credentials

        try:
            cred = Credentials.from_service_account_info(
                json.loads(service_account), scopes=["https://www.googleapis.com/auth/bigquery.readonly"])
            cred.refresh(Request())
        except Exception as e:  # khong in noi dung loi: co the kem mot phan khoa
            raise AppListError(f"Khoa BigQuery khong dung duoc ({type(e).__name__}).") from None
        token = cred.token
    ids: set = set()
    params = {"selectedFields": "app_id", "maxResults": 10000}
    while True:
        page = _get(BQ_URL + APPS_INFO_PATH, {"Authorization": f"Bearer {token}"}, params, "bang apps_info", retry)
        ids |= {row["f"][0]["v"] for row in page.get("rows") or [] if row["f"][0]["v"]}
        if not page.get("pageToken"):
            return ids
        params = {**params, "pageToken": page["pageToken"]}


def resolve_apps(config: Mapping[str, Any], retry: bool = True) -> Tuple[List[str], List[Tuple[str, str, str]]]:
    """(app se keo, [(app EZG khong keo, trang thai, ly do)])."""
    account = account_apps(config["api_token"], retry)
    own = own_apps(config["bigquery_service_account"], retry)
    excluded = {a.strip() for a in config.get("excluded_app_ids") or []}
    pull, left_out = [], []
    for app_id in sorted(set(account) & own):
        name = account[app_id].strip()
        if app_id in excluded:
            left_out.append((app_id, "excluded", "Nam trong o app loai tru"))
        elif not name or name == app_id:
            left_out.append((app_id, "pending", "AF chua co ten app (dau hieu Pending)"))
        else:
            pull.append(app_id)
    logger.info(f"Token thay {len(account)} app, {len(set(account) & own)} app cua EZG, keo {len(pull)}: {', '.join(pull)}")
    for app_id, status, _ in left_out:
        logger.info(f"Khong keo {app_id}: {status}")
    for app_id in sorted(excluded - set(account)):
        logger.warning(f"App loai tru {app_id} khong co trong tai khoan AF, kiem tra lai chinh ta.")
    if not pull:
        raise AppListError("Khong con app nao de keo sau khi loc.")
    if len(pull) * 2 * 2 > CALLS_PER_DAY:
        logger.warning(f"{len(pull)} app x 2 bao cao x 2 lan/ngay vuot {CALLS_PER_DAY} luot/ngay cua AF.")
    return pull, left_out
