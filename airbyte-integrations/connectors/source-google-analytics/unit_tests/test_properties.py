"""python -m unittest discover -s unit_tests   (không gọi mạng)"""
import unittest
from unittest import mock

import requests

from source_google_analytics import properties as P
from source_google_analytics.source import SourceGoogleAnalytics

MANUAL = [{"property_id": "111111111", "property_name": "Game A", "package_name": "com.a"}]
STREAMS = {
    "222222222": [{"iosAppStreamData": {"bundleId": "com.b.ios"}}, {"androidAppStreamData": {"packageName": "com.b"}}],
    "333333333": [{"webStreamData": {"defaultUri": "https://x"}}],
    "444444444": [{"iosAppStreamData": {"bundleId": "com.d"}}],
}


class Session:
    down = ()

    def __init__(self, *_):
        pass

    def get(self, url, params, timeout):
        path = url.replace(P.ADMIN_API + "/", "")
        r = mock.Mock(raise_for_status=lambda: None)
        if any(x in path for x in self.down):
            r.raise_for_status = mock.Mock(side_effect=requests.HTTPError("403 forbidden"))
        elif path == "accountSummaries":
            ids = ["111111111", "222222222", "333333333"] if "pageToken" not in params else ["444444444", "222222222"]
            r.json = lambda: {"accountSummaries": [{"propertySummaries": [{"property": f"properties/{i}", "displayName": f"p{i[0]}"} for i in ids]}],
                              **({} if "pageToken" in params else {"nextPageToken": "t"})}
        else:
            r.json = lambda: {"dataStreams": STREAMS[path.split("/")[1]]}
        return r


@mock.patch.object(P.service_account.Credentials, "from_service_account_info", lambda *a, **k: None)
class Discovery(unittest.TestCase):
    def ids(self, down=(), **kw):
        with mock.patch.object(P, "AuthorizedSession", type("S", (Session,), {"down": down})):
            return [(p["property_id"], p["package_name"]) for p in P.PropertyList("{}", MANUAL, **kw).get()]

    def test_off_keeps_the_manual_list(self):
        with mock.patch.object(P, "AuthorizedSession", side_effect=AssertionError("không được gọi mạng")):
            self.assertEqual(P.PropertyList("{}", MANUAL).get(), MANUAL)

    def test_adds_new_apps_once_and_skips_websites(self):
        self.assertEqual(self.ids(auto_discover=True), [("111111111", "com.a"), ("222222222", "com.b"), ("444444444", "com.d")])

    def test_name_does_not_follow_the_ga_display_name(self):
        with mock.patch.object(P, "AuthorizedSession", Session):
            self.assertEqual([p["property_name"] for p in P.PropertyList("{}", MANUAL, True).get()], ["Game A", "com.b", "com.d"])

    def test_exclude(self):
        self.assertEqual(self.ids(auto_discover=True, exclude=["222222222"]), [("111111111", "com.a"), ("444444444", "com.d")])

    def test_failure_falls_back(self):
        self.assertEqual(self.ids(auto_discover=True, down=("accountSummaries",)), [("111111111", "com.a")])
        self.assertEqual(self.ids(auto_discover=True, down=("222222222",)), [("111111111", "com.a"), ("444444444", "com.d")])


class Reading(unittest.TestCase):
    CONFIG = {"credentials": {"credentials_json": "{}"}, "list_properties_name_and_id_as_dict": MANUAL,
              "daily_reports": [{"report_name": "r", "metrics": ["newUsers"], "start_date": "2026-01-01"}],
              "daily_cohort_reports": [{"report_name": "c", "metrics": ["cohortActiveUsers"], "start_date": "2026-01-01", "cohort_range": 7}]}

    def test_check_lists_discovered_and_survives_a_failed_discovery(self):
        with mock.patch("source_google_analytics.source.GA4Client.check"), \
             mock.patch.object(P.service_account.Credentials, "from_service_account_info", lambda *a, **k: None):
            for down, line in (((), "222222222 (com.b)"), (("accountSummaries",), "Không dò được")):
                with mock.patch.object(P, "AuthorizedSession", type("S", (Session,), {"down": down})), self.assertLogs("airbyte") as log:
                    self.assertEqual(SourceGoogleAnalytics().check_connection(None, {**self.CONFIG, "auto_discover_properties": True}), (True, None))
                self.assertIn(line, "\n".join(log.output))

    def test_only_a_discovered_property_may_fail(self):
        for stream in SourceGoogleAnalytics().streams(self.CONFIG):
            piece = next(iter(stream.stream_slices(None)))
            with mock.patch("source_google_analytics.streams.GA4Client.fetch", side_effect=RuntimeError("403")), \
                 mock.patch("source_google_analytics.streams.GA4Client.fetch_cohort", side_effect=RuntimeError("403")):
                with self.assertRaises(RuntimeError):
                    list(stream.read_records(None, stream_slice=piece))
                self.assertEqual(list(stream.read_records(None, stream_slice={**piece, "discovered": True})), [])


if __name__ == "__main__":
    unittest.main()
