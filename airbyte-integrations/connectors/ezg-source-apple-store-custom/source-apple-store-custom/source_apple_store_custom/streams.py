"""
Streams for source-apple-store-custom.

Streams:
  summary_sales     — Sales API, daily, per vendor
  financial_report  — Finance API, monthly, per vendor
  app_installations — Analytics API, daily, per app_id
  app_sessions      — Analytics API, daily, per app_id

Conventions (playbook §3.3):
  - All column names normalized to _Name_ via _normalize()
  - Metadata fields injected: _vendor_id_, _vendor_name_, _synced_at_
  - Lazy client (§3.1)
  - State per slice key (vendor_id or app_id)
  - Cursor stored as YYYY-MM-DD in state
"""

import logging
import re
from abc import ABC, abstractmethod
from datetime import date, datetime, timedelta
from typing import Any, Dict, Iterable, List, Mapping, MutableMapping, Optional

import pytz
from airbyte_cdk.models import FailureType
from airbyte_cdk.sources.streams import IncrementalMixin, Stream
from airbyte_cdk.utils.traced_exception import AirbyteTracedException

from .client import AppStoreAuthError, AppStoreClient
from .finance_detail_parser import parse_finance_detail, parse_summary_section, summary_mismatches

logger = logging.getLogger("airbyte")


# ─── Normalize ────────────────────────────────────────────────────────────────

def _normalize(col: str) -> str:
    """Convert any column name to BigQuery-safe _Name_ format. (§3.3)"""
    s = re.sub(r"[^0-9a-zA-Z]+", "_", str(col)).strip("_")
    return f"_{s}_"


# ─── Metadata constants ───────────────────────────────────────────────────────

META_VENDOR_ID   = _normalize("vendor_id")    # _vendor_id_
META_VENDOR_NAME = _normalize("vendor_name")  # _vendor_name_
META_SYNCED_AT   = _normalize("synced_at")    # _synced_at_
META_ROW_NUMBER   = _normalize("row_number")     # _row_number_
META_REPORT_MONTH = _normalize("report_month")   # _report_month_
META_SOURCE_REF   = _normalize("source_ref")     # _source_ref_


# ─── Base Stream ──────────────────────────────────────────────────────────────

# Co trong thong bao loi khi Apple tu choi vendor (401 / 403). source.read() dua vao day
# de giu job `failed` cho truong hop nay (khac voi loi stream thong thuong).
VENDOR_REJECTED_MARKER = "Apple rejected"


class BaseAppStoreStream(Stream, IncrementalMixin, ABC):
    """
    Base class for all Apple App Store streams.

    Lazy client pattern (§3.1): client is not created until read_records().
    State is tracked per-slice (vendor_id or app_id).
    """

    primary_key = None   # Must be set as class attribute in subclasses (§C)

    def __init__(
        self,
        vendors: List[Dict],
        apps_by_vendor: Dict[str, List[Dict]],
        start_date: str,
        lookback_days: int,
        get_last_x_days: bool,
        timezone: str,
    ):
        super().__init__()
        # Each vendor carries its own auth: vendor_id, vendor_name,
        # key_id, issuer_id, private_key
        self._vendors        = vendors
        self._apps_by_vendor = apps_by_vendor   # {vendor_id: [{app_id, app_name}]}
        self._start_date     = start_date       # YYYY-MM-DD
        self._lookback_days  = lookback_days
        self._get_last_x_days = get_last_x_days
        self._timezone       = timezone
        # Lazy clients, one per vendor_id (§3.1)
        self._clients: Dict[str, AppStoreClient] = {}
        self._state: MutableMapping[str, Any] = {}
        # Vendor bi Apple tu choi (401 / 403) trong lan doc nay: {vendor_id: mo ta loi}
        self._rejected_vendors: Dict[str, str] = {}

    # ── Lazy client per vendor ────────────────────────────────────────────────

    def _client_for(self, vendor: Dict) -> AppStoreClient:
        """Get or create a client using this vendor's own credentials."""
        vid = vendor["vendor_id"]
        if vid not in self._clients:
            self._clients[vid] = AppStoreClient(
                key_id=vendor["key_id"],
                issuer_id=vendor["issuer_id"],
                private_key=vendor["private_key"],
            )
        return self._clients[vid]

    # ── IncrementalMixin state ────────────────────────────────────────────────

    @property
    def state(self) -> MutableMapping[str, Any]:
        return self._state

    @state.setter
    def state(self, value: MutableMapping[str, Any]) -> None:
        self._state = value

    # ── Helpers ───────────────────────────────────────────────────────────────

    def _today(self) -> date:
        tz = pytz.timezone(self._timezone or "UTC")
        return datetime.now(tz).date()

    def _parse_date(self, value: str) -> Optional[date]:
        """Parse date from MM/DD/YYYY or YYYY-MM-DD."""
        for fmt in ("%m/%d/%Y", "%Y-%m-%d", "%Y-%m"):
            try:
                return datetime.strptime(value, fmt).date()
            except ValueError:
                pass
        return None

    def _inject_metadata(self, record: Dict, vendor: Dict) -> Dict:
        """Normalize keys + inject _vendor_id_, _vendor_name_, _synced_at_."""
        out = {_normalize(k): v for k, v in record.items() if k is not None}
        out[META_VENDOR_ID]   = vendor["vendor_id"]
        out[META_VENDOR_NAME] = vendor["vendor_name"]
        out[META_SYNCED_AT]   = datetime.utcnow().isoformat() + "Z"
        return out

    def get_json_schema(self) -> Dict[str, Any]:
        """Normalize property names in schema to _Name_. (§3.3)"""
        schema = super().get_json_schema()
        props  = schema.get("properties", {})
        schema["properties"] = {_normalize(k): v for k, v in props.items()}
        return schema

    def _date_range(self, slice_key: str, cursor_raw: Optional[str] = None) -> Iterable[date]:
        """
        Yield dates to sync.

        get_last_x_days=True → yield last lookback_days dates regardless of cursor.
        get_last_x_days=False → yield from (cursor - lookback_days) to yesterday.
        """
        today = self._today()
        end   = today - timedelta(days=1)    # yesterday; today's data not complete

        if self._get_last_x_days:
            start = today - timedelta(days=self._lookback_days)
        else:
            saved_cursor = self._state.get(slice_key, {}).get(self.cursor_field)
            if saved_cursor:
                cursor_date = self._parse_date(saved_cursor)
                start = (cursor_date - timedelta(days=self._lookback_days)) if cursor_date else \
                        datetime.strptime(self._start_date, "%Y-%m-%d").date()
            else:
                start = datetime.strptime(self._start_date, "%Y-%m-%d").date()

        current = start
        while current <= end:
            yield current
            current += timedelta(days=1)

    def _update_state(self, slice_key: str, cursor_value: str) -> None:
        """Update state cursor for a slice (ISO format YYYY-MM-DD)."""
        current = self._state.get(slice_key, {}).get(self.cursor_field, "")
        # Store as YYYY-MM-DD
        parsed = self._parse_date(cursor_value)
        new_iso = parsed.isoformat() if parsed else cursor_value
        if not current or new_iso > current:
            self._state.setdefault(slice_key, {})[self.cursor_field] = new_iso

    # ── Co lap loi theo vendor ────────────────────────────────────────────────
    #
    # 1 tai khoan Apple bi tu choi (401 / 403) khong duoc chan cac tai khoan con
    # lai. Cach lam cho cac stream chia slice theo vendor:
    #   1. read_records() bat AppStoreAuthError cua vendor do, ghi lai, dung slice.
    #      Cursor cua vendor loi giu nguyen (state theo tung vendor_id), nen khi
    #      Apple thong lai thi lan sync sau tu doc bu tu cursor - lookback_days.
    #   2. Sau slice cuoi, _vendor_slices() raise AirbyteTracedException neu co
    #      vendor bi bo qua. CDK da phat state sau tung slice truoc do, nen du lieu
    #      va cursor cua vendor lanh van duoc giu; stream ket thuc INCOMPLETE va
    #      job succeeded + WARNING neu con vendor keo duoc, failed neu moi vendor deu
    #      bi tu choi (xem SourceAppleAppStore.read); luon neu ro ten vendor.

    def _vendor_slices(self) -> Iterable[Mapping[str, Any]]:
        """Moi vendor 1 slice; het slice thi bao loi neu co vendor bi Apple tu choi."""
        self._rejected_vendors = {}
        for vendor in self._vendors:
            yield {"vendor": vendor}
        self._raise_if_vendors_rejected()

    def _skip_rejected_vendor(self, vendor: Dict, exc: AppStoreAuthError) -> None:
        vendor_id   = vendor["vendor_id"]
        vendor_name = vendor.get("vendor_name", vendor_id)
        description = f"'{vendor_name}' ({vendor_id}): {exc}"
        self._rejected_vendors[vendor_id] = description
        logger.error(
            f"[{self.name}] Apple rejected vendor {description} "
            f"-- skipping this vendor; the other vendors continue."
        )

    def _raise_if_vendors_rejected(self) -> None:
        if not self._rejected_vendors:
            return
        rejected = len(self._rejected_vendors)
        total    = len(self._vendors)
        details  = " || ".join(self._rejected_vendors.values())
        synced   = (
            f"The other {total - rejected} vendor(s) were synced."
            if rejected < total else "No vendor was synced."
        )
        message = (
            f"Stream {self.name}: {VENDOR_REJECTED_MARKER} {rejected} of {total} vendor(s): "
            f"{details} -- {synced} Fix access for the rejected vendor(s) in App Store "
            f"Connect; the next sync backfills them automatically."
        )
        raise AirbyteTracedException(
            message=message,
            internal_message=message,
            failure_type=FailureType.config_error,
        )


# ─── Summary Sales Stream ─────────────────────────────────────────────────────

class SummarySalesStream(BaseAppStoreStream):
    """
    Daily aggregated sales and download data.
    Source: GET /v1/salesReports (Sales API)
    Cursor: Begin Date (MM/DD/YYYY in report → stored as YYYY-MM-DD in state)
    Ref: https://developer.apple.com/help/app-store-connect/reference/reporting/summary-sales-report
    """

    name        = "summary_sales"
    cursor_field = _normalize("Begin Date")   # _Begin_Date_
    primary_key = [
        META_VENDOR_ID,
        _normalize("Begin Date"),             # _Begin_Date_
        _normalize("SKU"),                    # _SKU_
        _normalize("Country Code"),           # _Country_Code_
        _normalize("Device"),                 # _Device_
        _normalize("Product Type Identifier"),# _Product_Type_Identifier_
        _normalize("Subscription"),           # _Subscription_
        _normalize("Period"),                 # _Period_
        _normalize("Client"),                 # _Client_
        _normalize("Order Type"),             # _Order_Type_
    ]

    def stream_slices(self, **kwargs) -> Iterable[Mapping[str, Any]]:
        yield from self._vendor_slices()

    def read_records(
        self,
        stream_slice: Mapping[str, Any],
        **kwargs,
    ) -> Iterable[Mapping[str, Any]]:
        vendor    = stream_slice["vendor"]
        vendor_id = vendor["vendor_id"]
        client    = self._client_for(vendor)

        try:
            for day in self._date_range(slice_key=vendor_id):
                date_str = day.strftime("%Y-%m-%d")
                logger.info(f"[summary_sales] vendor={vendor_id} date={date_str}")

                content = client.fetch_sales_report(vendor_id, date_str)
                if not content:
                    logger.debug(f"No data for vendor={vendor_id} date={date_str}")
                    continue

                for raw in client.parse_gzip_tsv(content):
                    record = self._inject_metadata(raw, vendor)
                    # Update state cursor
                    cursor_val = record.get(self.cursor_field)
                    if cursor_val:
                        self._update_state(vendor_id, cursor_val)
                    yield record
        except AppStoreAuthError as exc:
            self._skip_rejected_vendor(vendor, exc)

    def get_updated_state(
        self,
        current_stream_state: MutableMapping[str, Any],
        latest_record: Mapping[str, Any],
    ) -> MutableMapping[str, Any]:
        vendor_id  = latest_record.get(META_VENDOR_ID)
        cursor_val = latest_record.get(self.cursor_field)
        if vendor_id and cursor_val:
            self._update_state(vendor_id, cursor_val)
        return self._state


# ─── Financial Report Stream ──────────────────────────────────────────────────

class FinancialReportStream(BaseAppStoreStream):
    """
    Monthly actual proceeds (post Apple commission + tax).
    Source: GET /v1/financeReports (Finance API)
    Cursor: Start Date (MM/DD/YYYY → stored as YYYY-MM-DD)
    Frequency: Monthly (Apple fiscal calendar)
    Ref: https://developer.apple.com/help/app-store-connect/reference/reporting/financial-report-fields
    """

    name         = "financial_report"
    cursor_field = _normalize("Start Date")   # _Start_Date_
    primary_key  = [
        META_VENDOR_ID,
        _normalize("Start Date"),             # _Start_Date_
        _normalize("Vendor Identifier"),      # _Vendor_Identifier_
        _normalize("Country Of Sale"),        # _Country_Of_Sale_
        _normalize("Product Type Identifier"),# _Product_Type_Identifier_
        _normalize("Sales or Return"),         # _Sales_or_Return_
        _normalize("Promo Code"),             # _Promo_Code_
    ]

    # Apple financeReports reportDate la FISCAL month, di TRUOC ky giao dich ~3 thang.
    # Neu chan tran theo thang calendar thi kho luon tre ~3 thang du Apple da publish.
    # Noi tran them fiscal_lead_months; ky nao Apple chua co tra 404 -> skip an toan
    # (fetch_finance*_report dung allow_404=True).
    FISCAL_LEAD_MONTHS = 3

    @staticmethod
    def _add_months(d, n: int):
        """Cong n thang vao dau thang cua d (khong dung dateutil)."""
        y, m = d.year, d.month - 1 + n
        return d.replace(year=y + m // 12, month=m % 12 + 1, day=1)

    def _month_range(self, vendor_id: str) -> Iterable[str]:
        """Yield YYYY-MM reportDate strings tu start_date (hoac cursor) den thang calendar
        gan nhat + FISCAL_LEAD_MONTHS (de bat kip fiscal reportDate di truoc lich duong)."""
        today       = self._today()
        last_month  = self._add_months(today.replace(day=1), -1)     # dau thang calendar truoc
        end_month   = self._add_months(last_month, self.FISCAL_LEAD_MONTHS)

        if self._get_last_x_days:
            start_month = last_month
        else:
            saved = self._state.get(vendor_id, {}).get(self.cursor_field)
            if saved:
                parsed = self._parse_date(saved)
                start_month = parsed.replace(day=1) if parsed else \
                              datetime.strptime(self._start_date, "%Y-%m-%d").date().replace(day=1)
            else:
                start_month = datetime.strptime(self._start_date, "%Y-%m-%d").date().replace(day=1)

        current = start_month
        while current <= end_month:
            yield current.strftime("%Y-%m")
            current = self._add_months(current, 1)

    def stream_slices(self, **kwargs) -> Iterable[Mapping[str, Any]]:
        yield from self._vendor_slices()

    def read_records(
        self,
        stream_slice: Mapping[str, Any],
        **kwargs,
    ) -> Iterable[Mapping[str, Any]]:
        vendor    = stream_slice["vendor"]
        vendor_id = vendor["vendor_id"]
        client    = self._client_for(vendor)

        try:
            for year_month in self._month_range(vendor_id):
                logger.info(f"[financial_report] vendor={vendor_id} month={year_month}")

                content = client.fetch_finance_report(vendor_id, year_month)
                if not content:
                    logger.debug(f"No financial data for vendor={vendor_id} month={year_month}")
                    continue

                for raw in client.parse_gzip_tsv(content):
                    record = self._inject_metadata(raw, vendor)
                    cursor_val = record.get(self.cursor_field)
                    if cursor_val:
                        self._update_state(vendor_id, cursor_val)
                    yield record
        except AppStoreAuthError as exc:
            self._skip_rejected_vendor(vendor, exc)

    def get_updated_state(
        self,
        current_stream_state: MutableMapping[str, Any],
        latest_record: Mapping[str, Any],
    ) -> MutableMapping[str, Any]:
        vendor_id  = latest_record.get(META_VENDOR_ID)
        cursor_val = latest_record.get(self.cursor_field)
        if vendor_id and cursor_val:
            self._update_state(vendor_id, cursor_val)
        return self._state


# ─── Base Analytics Stream ────────────────────────────────────────────────────

class BaseAnalyticsStream(BaseAppStoreStream, ABC):
    """
    Base for Analytics API streams (app_installations, app_sessions).

    5-step flow per app per date:
      1. Create/reuse ONGOING request
      2. Create ONE_TIME_SNAPSHOT for backfill (once per app)
      3. Get report_id for report_name
      4. Get instance_ids for date
      5. Get segment URLs → download → parse TSV

    State per app_id:
      {
        "ongoing_request_id":  "...",
        "snapshot_request_id": "...",
        "snapshot_done":       True/False,
        "cursor":              "YYYY-MM-DD"
      }
    Ref: https://developer.apple.com/documentation/analytics-reports
    """

    cursor_field = _normalize("date")    # _date_

    @property
    @abstractmethod
    def report_name(self) -> str:
        """Analytics report name: 'APP_INSTALLS' | 'APP_SESSIONS'"""
        ...

    def _get_app_state(self, state_key: str) -> Dict[str, Any]:
        return self._state.get(state_key, {})

    def _save_app_state(self, state_key: str, **kwargs) -> None:
        self._state.setdefault(state_key, {}).update(kwargs)

    def stream_slices(self, **kwargs) -> Iterable[Mapping[str, Any]]:
        """One slice per (vendor, app). Apps are discovered per vendor."""
        for vendor in self._vendors:
            vid = vendor["vendor_id"]
            for app in self._apps_by_vendor.get(vid, []):
                yield {"app": app, "vendor": vendor}

    def read_records(
        self,
        stream_slice: Mapping[str, Any],
        **kwargs,
    ) -> Iterable[Mapping[str, Any]]:
        app       = stream_slice["app"]
        vendor    = stream_slice["vendor"]
        vendor_id = vendor["vendor_id"]
        app_id    = app["app_id"]
        client    = self._client_for(vendor)

        # State keyed by vendor_id:app_id so apps with same id across
        # different accounts don't collide
        state_key = f"{vendor_id}:{app_id}"

        app_state           = self._get_app_state(state_key)
        ongoing_request_id  = app_state.get("ongoing_request_id")
        snapshot_request_id = app_state.get("snapshot_request_id")
        snapshot_done       = app_state.get("snapshot_done", False)

        for day in self._date_range(slice_key=state_key):
            date_str = day.strftime("%Y-%m-%d")
            logger.info(f"[{self.name}] vendor={vendor_id} app={app_id} date={date_str}")

            records, ongoing_request_id, snapshot_request_id, snapshot_done = \
                client.fetch_analytics_data(
                    app_id=app_id,
                    report_name=self.report_name,
                    date=date_str,
                    ongoing_request_id=ongoing_request_id,
                    snapshot_request_id=snapshot_request_id,
                    snapshot_done=snapshot_done,
                )

            # Persist analytics request IDs in state after every date
            self._save_app_state(
                state_key,
                ongoing_request_id=ongoing_request_id,
                snapshot_request_id=snapshot_request_id,
                snapshot_done=snapshot_done,
            )

            for raw in records:
                record = self._inject_metadata(raw, vendor)
                cursor_val = record.get(self.cursor_field)
                if cursor_val:
                    self._update_state(state_key, cursor_val)
                    self._save_app_state(
                        state_key, **{self.cursor_field: self._state[state_key][self.cursor_field]}
                    )
                yield record

    def get_updated_state(
        self,
        current_stream_state: MutableMapping[str, Any],
        latest_record: Mapping[str, Any],
    ) -> MutableMapping[str, Any]:
        # State already updated in read_records; return current state
        return self._state


# ─── App Installations Stream ─────────────────────────────────────────────────

class AppInstallationsStream(BaseAnalyticsStream):
    """
    App Store install and delete activity (Standard report).
    report_name: APP_INSTALLS
    Ref: https://developer.apple.com/documentation/analytics-reports/app-installs
    """

    name        = "app_installations"
    report_name = "APP_INSTALLS"
    primary_key = [
        META_VENDOR_ID,
        _normalize("date"),             # _date_
        _normalize("app_apple_id"),     # _app_apple_id_
        _normalize("event"),            # _event_
        _normalize("source_type"),      # _source_type_
        _normalize("territory"),        # _territory_
        _normalize("device"),           # _device_
        _normalize("platform_version"), # _platform_version_
    ]


# ─── App Sessions Stream ──────────────────────────────────────────────────────

class AppSessionsStream(BaseAnalyticsStream):
    """
    Session counts and active devices (DAU proxy) per app.
    report_name: APP_SESSIONS
    Ref: https://developer.apple.com/documentation/analytics-reports/app-sessions
    """

    name        = "app_sessions"
    report_name = "APP_SESSIONS"
    primary_key = [
        META_VENDOR_ID,
        _normalize("date"),             # _date_
        _normalize("app_apple_id"),     # _app_apple_id_
        _normalize("source_type"),      # _source_type_
        _normalize("device"),           # _device_
        _normalize("territory"),        # _territory_
        _normalize("platform_version"), # _platform_version_
    ]


# ─── Financial Report Detail Stream ───────────────────────────────────────────

class FinancialReportDetailStream(FinancialReportStream):
    """
    Monthly transaction-level financial detail.
    Source: GET /v1/financeReports  (reportType=FINANCE_DETAIL, regionCode=Z1)
    Cursor: report_month (YYYY-MM fiscal)
    Frequency: Monthly (Apple fiscal calendar)

    Ke thua FinancialReportStream de dung lai _month_range() / _update_state() /
    get_updated_state(). Chi override name, cursor, PK va read_records.

    Khac financial_report (FINANCIAL/ZZ):
      - Co Transaction Date + Settlement Date o muc tung giao dich
      - File co preamble 3 dong -> parse bang parse_finance_detail(), KHONG
        dung parse_gzip_tsv() (se tra ve 2 dong rac, xem finance_detail_parser)
      - Start Date / End Date nam o preamble -> gan vao moi dong, giu nguyen ten
      - Ten cot khac: "Sale or Return" (so it), "Country of Sale" (chu 'of' thuong)

    Ref: https://developer.apple.com/help/app-store-connect/reference/reporting/financial-report-fields
    """

    name         = "financial_report_detail"
    cursor_field = META_REPORT_MONTH          # _report_month_ — luon co, khong phu thuoc preamble
    # PK chi tiet: gom moi cot dimension dinh nghia 1 dong giao dich, CONG _row_number_.
    # _row_number_ lam chot cuoi -> dam bao unique tuyet doi: 2 giao dich trung het moi cot
    # trong cung 1 file van khong bi gop (khong undercount). Da verify unique 37/37 va 38/38 (§5).
    primary_key  = [
        META_VENDOR_ID,                            # _vendor_id_
        META_REPORT_MONTH,                         # _report_month_
        _normalize("Transaction Date"),            # _Transaction_Date_
        _normalize("Settlement Date"),             # _Settlement_Date_
        _normalize("Apple Identifier"),            # _Apple_Identifier_  (id san pham IAP)
        _normalize("SKU"),                         # _SKU_
        _normalize("Product Type Identifier"),     # _Product_Type_Identifier_
        _normalize("Country of Sale"),             # _Country_of_Sale_
        _normalize("Quantity"),                    # _Quantity_
        _normalize("Extended Partner Share"),      # _Extended_Partner_Share_
        _normalize("Sale or Return"),              # _Sale_or_Return_
        _normalize("Order Type"),                  # _Order_Type_
        _normalize("Region"),                      # _Region_
        _normalize("Promo Code"),                  # _Promo_Code_
        META_ROW_NUMBER,                           # _row_number_ — chot cuoi chong undercount
    ]

    @staticmethod
    def _warn_if_rows_differ_from_file_summary(content: bytes, rows: list, vendor_id: str, year_month: str) -> None:
        """Doi soat rows voi bang summary theo country o cuoi chinh file Apple.

        Lech -> ghi WARNING (khong lam hong sync): day la dau hieu file bi doc thieu,
        nhu loi dung som tai dong trong Transaction Date o cac ban truoc 0.9.4.
        """
        try:
            problems = summary_mismatches(rows, parse_summary_section(content))
        except Exception as exc:                      # doi soat khong duoc lam hong sync
            logger.warning(f"[financial_report_detail] vendor={vendor_id} month={year_month}: summary check skipped ({exc})")
            return
        if not problems:
            return
        logger.warning(
            f"[financial_report_detail] vendor={vendor_id} month={year_month}: parsed rows do NOT match "
            f"the file's own country summary in {len(problems)} group(s) — data may be incomplete."
        )
        for problem in problems[:10]:
            logger.warning(f"[financial_report_detail]   {problem}")

    def read_records(
        self,
        stream_slice: Mapping[str, Any],
        **kwargs,
    ) -> Iterable[Mapping[str, Any]]:
        vendor    = stream_slice["vendor"]
        vendor_id = vendor["vendor_id"]
        client    = self._client_for(vendor)

        try:
            for year_month in self._month_range(vendor_id):
                logger.info(f"[financial_report_detail] vendor={vendor_id} month={year_month}")

                content = client.fetch_finance_detail_report(vendor_id, year_month)
                if not content:
                    logger.debug(f"No finance detail for vendor={vendor_id} month={year_month}")
                    continue

                preamble, _header, rows = parse_finance_detail(content)
                logger.info(
                    f"[financial_report_detail] vendor={vendor_id} month={year_month}: "
                    f"{len(rows)} rows (period {preamble.get('Start Date')} → {preamble.get('End Date')})"
                )
                self._warn_if_rows_differ_from_file_summary(content, rows, vendor_id, year_month)

                source_ref = (
                    f"financeReports?reportType=FINANCE_DETAIL&regionCode=Z1"
                    f"&reportDate={year_month}&vendorNumber={vendor_id}"
                )

                for row_number, raw in enumerate(rows, start=1):
                    record = self._inject_metadata(raw, vendor)
                    record[META_REPORT_MONTH] = year_month
                    record[META_ROW_NUMBER]   = row_number
                    record[META_SOURCE_REF]   = source_ref
                    # Start Date / End Date nam o preamble cua file, khong phai cot data.
                    # Giu nguyen ten goc de dong bo voi financial_report.
                    record[_normalize("Start Date")] = preamble.get("Start Date")
                    record[_normalize("End Date")]   = preamble.get("End Date")

                    self._update_state(vendor_id, year_month)
                    yield record
        except AppStoreAuthError as exc:
            self._skip_rejected_vendor(vendor, exc)
