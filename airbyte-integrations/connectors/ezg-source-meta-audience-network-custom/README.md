# ezg-source-meta-audience-network-custom

> Thư mục: `airbyte-integrations/connectors/ezg-source-meta-audience-network-custom` (đổi tên 23/11/2026). Image Docker và connector trên Airbyte **giữ tên cũ**: `dataezg/source-meta-audience-network-custom`.

Custom Airbyte source: Meta Audience Network Reporting API v2 -> BigQuery (doanh thu quang cao lay truc tiep tu Meta Audience Network, de doi soat voi so uoc tinh cua AppLovin MAX — ad source `FACEBOOK_NETWORK`).
Streams (incremental, cursor `date`, multi-account):
- `meta_audience_network_by_platform` — ngay x platform. Thay 100% doanh thu -> so chuan de doi chieu.
- `meta_audience_network_by_app` — ngay x property (app) x platform, kem cot `app` (Facebook app ID). Thay khoang 92% doanh thu.
- `meta_audience_network_by_app_country` — ngay x property x platform x country, kem cot `app`. Thay khoang 44% doanh thu; impression / request du 100%.
- `meta_audience_network_hourly_imp` — GIO (UTC) x property x platform x country, chi cot `imp` (kem cot `app`). Dung de chia doanh thu 1 ngay Pacific sang 2 ngay UTC o dbt. Moi lan sync lay lai 47 gio gan nhat -> **connection phai chay it nhat moi ngay 1 lan**, nghi qua 1 ngay la mat gio cua khoang nghi (API khong cho lay lai).
- `meta_audience_network_apps` (v1.2.0) — danh muc app: property x app Facebook x platform, kem `app_name`, `package_name` (lay tu link Google Play), `itunes_id`, link store. Tu v1.3.0 KHONG bat buoc (cot `app` da co san tren 3 stream tren); chi tick khi can ten app / `package_name`.
5 stream CO DINH (khong con tuy chon `breakdowns`); stream nao khong can thi bo tick khi tao connection.

Docs API: https://developers.facebook.com/docs/audience-network/optimization/report-api/guide-v2

## Nguon goc
- Khung theo `source-pubscale-custom` v1.0.1 / `source-applovin-max-custom` v1.8.0 (multi-account, incremental + lookback, cursor theo tung account, khong +1, clamp <= today, guard slice None).
- Khac khung: KHONG dung `HttpStream`. Response dang dai (moi dong 1 metric) va 1 o co the nam o nhieu trang -> moi slice doc het vao bo nho, gop thanh 1 record / o roi moi phat. Connector tu goi `requests` + retry (giong mintegral / pangle).
- `requirements.txt` = pin cua pubscale (Python 3.9, airbyte-cdk 0.51.1).

## API
- `GET https://graph.facebook.com/<version>/<business id>/adnetworkanalytics` (`<business id>` cung co the la property ID / app ID).
- Token: **long-lived USER access token** lay qua Facebook Login, quyen `read_audience_network_insights`, app Meta da qua App Review. **Token system user va token tao trong Monetization Manager / Business Manager bi API tu choi.**
- Tham so: `metrics` (bat buoc), `breakdowns`, `since`, `until` (khong bao gom voi aggregation theo ngay), `aggregation_period`, `limit` (toi da 2000), `after`.
- Response: `data[].results[]` = `{time, metric, breakdowns[{key, value}], value}`; `data[].omitted_results[]` = cac o KHONG duoc tra gia tri vi qua it impression; `paging.cursors.after`.
- **Ngay theo gio Pacific (PDT / PST)**, API khong co tham so timezone.
- So theo gio (`aggregation_period=hour`): `since` phai trong **48 gio** gan nhat (do 03/12/2026; nhan ngay, unix timestamp hoac ISO 8601). Impression theo gio du 100% o moi muc tach; doanh thu theo gio bi an gan het (khong tach: thay 34-58%, tach platform: gan nhu khong thay) -> KHONG lay duoc doanh thu dung theo ngay UTC, chi chia uoc tinh theo impression.
- Gioi han: toi da 8 ngay / request dong bo; du lieu giu 540 ngay; 250 query / phut. So ngay co the dieu chinh nhe sau khi chot.

## Connector
- Config `accounts[]`: `account_name`, `business_id`, `access_token` (secret).
- Token gui bang header `Authorization: Bearer` (khong nam trong URL); KHONG di theo `paging.next` (URL do chua access_token) ma phan trang bang cursor `after`.
- Mui gio: 3 stream theo ngay la **ngay Pacific, khong doi duoc** (ngoai le so voi cac connector khac deu UTC). Moi record co `report_timezone` = `America/Los_Angeles` va `period_start_utc` (moc bat dau ngay theo UTC) de doi chieu.
- Quy ve ngay UTC lam o dbt bang `meta_audience_network_hourly_imp`: 1 ngay Pacific nam tren 2 ngay UTC; chia doanh thu cua ngay Pacific theo ti le impression cua tung gio (cot `date` = ngay Pacific cua gio do, `date_utc` + `hour_utc` = ngay, gio UTC, `period_start_utc` = moc dau gio). Day la uoc tinh (coi gia moi impression nhu nhau giua cac gio); tong khong doi. Ngay khong co du lieu gio (truoc khi connector chay, hoac luc connector nghi) thi dung ti le co dinh 16/24 - 8/24 (PST) hoac 17/24 - 7/24 (PDT).
- Stream theo gio khong dung `start_date`, `number_days_backward`, `get_last_X_days`, `window_days`, `metrics`: luon lay `imp` cua 47 gio gan nhat, 1 slice / account; gio da lay se duoc ghi de boi lan sync sau (Append + Deduped) cho den khi ra khoi cua so 48 gio.
- Ten cot metric bo tien to `fb_ad_network_`: `request, filled_request, imp, click, revenue` (+ `cpm, ctr, fill_rate, show_rate, bidding_*` neu chon).
- `revenue_omitted` = true khi Meta an doanh thu cua o do (`revenue` = null). Tach cang nhieu chieu thi cang nhieu o bi an -> **tong `revenue` cua 2 stream chi tiet THAP hon thuc te; so day du lay tu `meta_audience_network_by_platform`.**
- Nguong do tren du lieu that (26/11/2026, Meta khong cong bo): o co >= 100 impression / ngay thi co doanh thu, duoi 100 thi bi an; so dem (imp, request, click) khong bao gio bi an.
- Phan doanh thu bi an = so `by_platform` - tong phan thay duoc; phan bo (vi du theo ty le impression) lam o dbt, KHONG lam trong connector.
- `property` = ID property Audience Network (so), khong kem ten; apps_info khong co cot nay. Doi sang ma game (v1.3.0): noi cot `app` (Facebook app ID, co san tren `by_app`, `by_app_country`, `hourly_imp`) voi `dim_general.apps_info.fb_app_id`. Cach cu van dung duoc: noi `property` + `platform` voi stream `meta_audience_network_apps` de lay `package_name`, roi noi apps_info theo `package_name` + `platform` (apps_info ghi cung 1 `package_name` cho ca Android va iOS, viet hoa `ANDROID` / `IOS`).
- Cot `app` (v1.3.0): connector gui them breakdown `app` cho `by_app`, `by_app_country`, `hourly_imp`. Moi property gan dung 1 app nen so dong, so dem, doanh thu, so o bi an KHONG doi (do 29/06 -> 03/12/2026). `app` KHONG nam trong khoa chinh; neu 1 khoa chinh co > 1 app thi sync DUNG va bao ro (khi do them `app` vao khoa chinh roi nap lai). `by_platform` khong tach theo app nen khong co cot nay.
- Stream `apps`: query theo ngay voi breakdowns `property, app, platform` (metric request + imp; cung `start_date`, lookback, `window_days` nhu 3 stream theo ngay), gop moi cap 1 dong / cua so; `date` = ngay Pacific gan nhat cap do co request / impression trong cua so vua doc (dong moi nhat ghi de dong cu). `app` = ID app Facebook (= `fb_app_id` trong apps_info). Ten + link store lay bang `GET /<app id>?fields=name,object_store_urls`, moi app 1 lan / lan sync.
- Stream `apps`: app khong hoi duoc ten (bi xoa, token khong co quyen) -> KHONG phat dong cho app do (dong cu o dich giu nguyen), ghi warning, sync van chay. App khong co link Google Play tren Meta -> `package_name` = null -> khong noi duoc apps_info, can bo sung link store cho app do tren Meta. Dong `platform` = `unknown` khong noi duoc apps_info.
- PK: `by_platform` = `account_name, date, platform`; `by_app` = `account_name, date, property, platform`; `by_app_country` = `account_name, date, property, platform, country`; `hourly_imp` = `account_name, period_start_utc, property, platform, country`; `apps` = `account_name, property, app, platform`. Cot `app` cua `by_app` / `by_app_country` / `hourly_imp` khong nam trong PK.
- Slice = account x cua so `window_days` ngay (mac dinh 7 = toi da).
- Start som hon 539 ngay -> tu clamp va ghi warning.
- Incremental: start = cursor - `number_days_backward` (mac dinh **14**); `get_last_X_days` bo qua start_date; cursor khong +1, clamp <= today (Pacific). Moi stream co state rieng.
- Cursor theo TUNG account; state emit = MIN(max_date cac account). Account nao loi giua chung thi state dung o cua so cuoi account do doc xong.
- Retry toi da 5 lan (5s, 10s, 20s, 40s) cho loi mang, HTTP 429 / 5xx, error code tam thoi cua Graph (1, 2, 4, 17, 341, 613); loi khac dung ngay.
- Loi token: code 190 -> bao "token het han / khong hop le"; thong bao co "Facebook Login" -> bao "API khong nhan token system user".
- Chot chan nap sai (sync DUNG va bao ro): trung o (time, breakdowns, metric); trung khoa chinh (gom ca truong hop 1 khoa co > 1 `app`).
- Rate limit: >= 0.3 giay giua 2 request cung business.
- `graph_api_version` mac dinh `v27.0`, doi duoc khi Meta ngung ban cu.

## Test local (khong can Docker, khong can token that)
```bash
python main.py spec
python main.py discover --config secrets/test_config.json
python integration_tests/mock_test.py        # server gia: gop dong dai, phan trang, Pacific, omitted, lookback, loi token, chot chan
python main.py check    --config secrets/config.json                 # token that (gitignored)
python main.py read     --config secrets/config.json --catalog integration_tests/configured_catalog.json
```
`META_AN_URL_BASE`, `META_AN_RETRY_BASE_SEC` chi dung cho test voi server gia; khong dat cac bien nay tren Airbyte.

## Build (tren VM: /home/data/airbyte-custom-ezg, nhanh chinh, thu muc `airbyte-integrations/connectors/ezg-source-meta-audience-network-custom`)
```bash
docker build -t dataezg/source-meta-audience-network-custom:v1.3.0 .
docker run --rm dataezg/source-meta-audience-network-custom:v1.3.0 spec | head -c 300
docker push dataezg/source-meta-audience-network-custom:v1.3.0
```
Airbyte: Settings -> Sources -> connector `Meta Audience Network Custom` -> doi tag thanh `v1.3.0` (lan dau: + New connector, image `dataezg/source-meta-audience-network-custom`).
Connection: 5 stream, Incremental | Append + Deduped -> `airbyte_data_export.meta_audience_network_by_platform`, `..._by_app`, `..._by_app_country`, `..._hourly_imp`, `..._apps`. Stream `..._apps` khong bat buoc tu v1.3.0. Nang tu v1.1.0 / v1.2.0 len v1.3.0: vao connection -> Schema -> Refresh source schema (Review changes) -> luu de nhan cot `app` moi; khoa chinh khong doi. Dong da nap truoc do chua co `app`: nap lai tu dau 2 stream `by_app`, `by_app_country` (xoa du lieu stream roi sync lai) de dien cot `app` cho lich su; `hourly_imp` tu dien cho 47 gio gan nhat, gio cu hon de trong `app` (khong anh huong vi chia gio noi bang `property`). Lich chay: it nhat moi ngay 1 lan (stream theo gio chi lay duoc 48 gio gan nhat).
Luu y van hanh: long-lived user token het han sau khoang 60 ngay neu khong co request. Tai lieu Meta ghi token duoc gia han moi ngay khi co goi Reporting API, nhung co phan anh nguoc -> theo doi; khi sync bao code 190 thi tao token moi va cap nhat source.

## v1.3.0 — Changelog
- THEM cot `app` (Facebook app ID = `dim_general.apps_info.fb_app_id`) vao 3 stream `by_app`, `by_app_country`, `hourly_imp` de noi thang sang apps_info, khong can qua stream `apps`. Khoa chinh, ten stream, cac cot cu khong doi; `by_platform` khong doi.
- Chot chan moi: 1 khoa chinh co > 1 `app` -> sync dung, bao ro (khong ghi de so lieu).
- Test voi server gia: 67/67 dat.
- DA xac nhan voi token that (03/12/2026, 29/06 -> 03/12 Pacific), so co / khong co breakdown `app`: `by_app` 681 dong, imp 3.265.495, revenue 12.397,37, 269 dong bi an doanh thu; `by_app_country` 31.855 dong, revenue 8.827,99, 26.882 dong bi an; `hourly_imp` 1.087 dong, imp 4.560 -> chenh 0 o moi chi so. 14 property = 14 app, 0 khoa co > 1 app, 0 dong thieu `app`.

## v1.2.0 — Changelog
- THEM stream `meta_audience_network_apps` (danh muc property -> app Facebook -> ten app, `package_name`, `itunes_id`, link store) de dbt noi sang `dim_general.apps_info` theo `package_name` + `platform`. 4 stream cu khong doi (ten, khoa, cot).
- Tach ham goi Graph API dung chung (`_graph_get`) cho `adnetworkanalytics` va node app.
- Test voi server gia: 61/61 dat.
- DA xac nhan voi token that (03/12/2026, 09/11 -> 02/12 Pacific): 17 cap property x app x platform (14 property, 14 app), khong null khoa; noi duoc apps_info theo `package_name` + `platform` 15/17. 2 cap khong noi duoc: app `Ant Realm: Idle Colony` khong co link Google Play tren Meta (`package_name` null), va dong `platform` = `unknown` cua app shadow.dungeon (2 impression).
- Do them: node property khong hoi ten truc tiep duoc (`GET /<property id>?fields=name` loi code 100) -> phai di qua breakdown `app`.

## v1.1.0 — Changelog
- DOI STREAM (khong tuong thich nguoc; chua co source nao tren Airbyte dung v1.0.0): bo `meta_audience_network_report` + `meta_audience_network_total`, thay bang 3 stream co dinh `by_platform`, `by_app`, `by_app_country`; bo tuy chon `breakdowns` (config cu con truong nay thi bo qua, ghi warning). Ly do: mart doanh thu can ngay x game x quoc gia x platform, va Meta an doanh thu o o nho nen phai keo nhieu muc de biet phan bi an.
- THEM stream `meta_audience_network_hourly_imp` (03/12/2026): impression theo gio UTC x property x platform x country, de dbt quy doanh thu ngay Pacific ve ngay UTC. Do voi token that 03/12/2026: 1.124 dong / 46 moc gio, khong trung khoa, khong null khoa, 0 dong imp bi an; ngay Pacific 01/12 cong gio = 2.230 impression = dung so theo ngay, trong do 70,0% thuoc ngay UTC 01/12 va 30,0% thuoc ngay UTC 02/12; `platform` theo gio co them gia tri `unknown` (2 impression).
- Test voi server gia: 48/48 dat.
- DA xac nhan voi token that (26/11/2026, 09/11 -> 25/11 Pacific, 1 account): `check` dat (long-lived user token dung loai); 3 stream khong trung khoa, khong null khoa; `by_platform` 34 dong, 0 dong bi an, 1.622,51 USD; `by_app` 189 dong (12 app), thay 92,1%; `by_app_country` 4.723 dong, thay 44,1%; impression 60.818 khop giua 3 stream. `platform` chi co `android`, `ios`.
- Thu them (khong thanh stream): country 68%, country x platform 65%, placement x country x platform 28% doanh thu thay duoc.
- Chua doi soat chinh xac voi AppLovin MAX (`FACEBOOK_NETWORK`): ngay Meta lech 8 gio so voi ngay UTC cua MAX; so tho tuan 09-15/11: MAX 734,42, Meta 756,69 (+3,0%). Chua build image.

## v1.0.0 — Changelog
- Khoi tao. Test voi server gia (Python 3.12, airbyte-cdk 0.51.1): spec / discover 2 stream / check (token system user va token het han bao ro, khong lo token) / gop dong dai ke ca o nam o 2 trang / ngay Pacific / revenue bi an / stream tong / incremental lookback 14 / clamp 540 ngay / clamp cursor tuong lai / retry loi tam thoi / account loi -> state khong vuot / trung o thi dung / token khong nam trong URL — 35/35 dat.
- CHUA xac nhan voi token that. Can kiem khi co token: (1) token dang co co dung loai API nhan khong (`check` se bao), (2) gia tri breakdown `placement` / `platform` that, (3) API co tra dong cho metric = 0 khong (hien: thieu dong -> so dem = 0, revenue = null), (4) `omitted_results` phan trang the nao, (5) chenh lech giua tong stream chi tiet va stream tong.
