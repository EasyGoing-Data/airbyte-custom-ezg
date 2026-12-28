# ezg-source-appsflyer-aggregate-custom

Custom Airbyte source: AppsFlyer Aggregate + Master API → BigQuery. Thay 2 connector Builder: "AppsFlyer Aggregate Data" (bản gốc v6: `builder_v6_goc.yaml`) và "Appsflyer Master API" (bản gốc v7: `builder_master_v7_goc.yaml`).

## Stream
| Stream | Khoá chính |
|---|---|
| `partners_by_date` | Date, Agency/PMD, Campaign, Media Source, app_id |
| `geo_by_date` | Date, Country, Campaign, Media Source, Agency/PMD, app_id |
| `master_ua_retention`, `master_activity` | App ID, Media Source, Partner, Campaign, Campaign ID, Adset, Adset ID, Ad, Ad ID, Channel, Install Time, GEO |
| `app_sync_status` | app_id, report, synced_at. `status` = `ok` / `skipped` / `pending` / `excluded`, kèm `error`, `records` |
| `master_app_sync_status` | như trên, dành cho 2 báo cáo Master |

Hai connection riêng: Aggregate (9:15, 18:15) chọn 3 stream đầu nhóm Aggregate; Master (16:00) chọn 2 stream Master + `master_app_sync_status`. Không chọn chung một stream ở cả hai.

Mọi stream có cột `synced_at` (một giá trị cho cả lượt). Sync mode: Incremental | Append + Deduped.

## Danh sách app (tự lấy mỗi lượt)
1. App list API: mọi app token thấy (71 app ngày 28/12/2026, gồm cả app công ty khác).
2. Chỉ giữ app có trong `easygoing-data.dim_general.apps_info`. App ngoài bảng này không bao giờ bị gọi báo cáo.
3. Bỏ app AF chưa có tên (tên trống hoặc trùng app_id). API không trả Active/Pending, đây là dấu hiệu suy ra.
4. Bỏ app trong ô `excluded_app_ids` (vd `id6763264062`, Pending nhưng đã có tên).

App ở bước 3, 4 được ghi vào `app_sync_status` (`report` = `app_list`, `status` = `pending` / `excluded`). Khoá BigQuery chỉ cần quyền đọc bảng `apps_info`.
Không lấy được danh sách: hỏng cả lượt, số cũ còn nguyên.

## Cách chạy
- Mỗi lượt kéo lại `number_days_backward` ngày gần nhất (mặc định 62), UTC. Gọi lần lượt từng app.
- HTTP 403 / 404 / 416 / 429, lỗi 5xx, lỗi mạng: chờ 75 giây, thử lại tối đa 2 lần. Vẫn lỗi thì bỏ qua app đó ở báo cáo đó, log `THIEU DU LIEU`, ghi `skipped` vào `app_sync_status`.
- Master API: chia khoảng 28 ngày, không giới hạn lượt gọi/ngày. Một khoảng lỗi thì app đó bị ghi `skipped`.
- 3 app liên tiếp lỗi: dừng, báo hỏng cả lượt (AF hỏng hoặc bị chặn toàn bộ). HTTP 401: dừng ngay.
- Check khi lưu: chỉ gọi App list API và đọc `apps_info`, không gọi báo cáo.
- Hạn mức AF: 120 lượt/ngày cả tài khoản (khoảng từ 3 ngày). Quá 30 app × 2 báo cáo × 2 lần/ngày là vượt.

## Lưu ý
- KHÔNG dùng `error_message_contains` trong `response_filters`: CDK đọc hết nội dung response 200 nên CSV ra 0 dòng mà vẫn báo thành công. Chỉ lọc bằng `http_codes`.
- KHÔNG đổi về Overwrite: app bị bỏ qua sẽ mất số ở bảng thô, dbt (`insert_overwrite` theo ngày) xoá theo.
- Dòng cũ không còn trên AF (vd campaign đổi tên) vẫn nằm trong bảng thô → dbt chỉ lấy dòng có `synced_at` mới nhất của từng app.

## Test, build
```bash
python integration_tests/mock_test.py   # server giả, không cần token
docker build -t dataezg/source-appsflyer-aggregate-custom:v1.1.0 .
docker run --rm dataezg/source-appsflyer-aggregate-custom:v1.1.0 spec | head -c 300
docker push dataezg/source-appsflyer-aggregate-custom:v1.1.0
```

## v1.1.0
- Thêm 2 báo cáo Master API. Chưa chạy với token thật.

## v1.0.0
- Khởi tạo từ manifest Builder v6. Token thật: job 2505 (28/12/2026), 6 app, 2 ngày, đạt.
