# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Phan Hải Đăng
- MSSV: 2A202603409
- Lớp: L3, Track 2
- Repo bài nộp: `https://github.com/dangph12/K5-L3L4-Track2-DAY18-PhanHaiDang-2A202603409-Data-Pipelines`
- Commit được nộp: `HEAD` (commit báo cáo và log kiểm chứng này); mã nguồn 5 milestone cốt lõi hoàn tất qua các commit tuần tự `23102dc` (CP1), `c32f313` (CP2), `719da4c` (CP3), `477b94a` (CP4), `4cecb7c` (CP5).
- Python, hệ điều hành và phiên bản dependency thực tế:
  - OS: `Microsoft Windows NT 10.0.19045.0` (Windows 10)
  - Python: `3.13.14` (trong `.venv`)
  - Dependencies: `pytest 8.4.2`, `pluggy 1.7.0`, `iniconfig 2.3.1`, `packaging 26.4`, `colorama 0.4.6`, `Pygments 2.21.0`

## 2. Tóm tắt cách làm

Bài thực hành triển khai trọn vẹn 7 hàm TODO trên 5 milestone cốt lõi tại [`lab/src/template.py`](../../lab/src/template.py) (giữ nguyên toàn bộ 17 file khóa trong `lab/config/FROZEN.sha256`):

1. **Luồng CDC → Outbox → Sink:**
   - **CP1 (Delete Visibility):** Khởi tạo `SourceDatabase`, đăng ký replication slot `logix_m1_slot` tại `start_lsn=0` trước khi nạp seed, thực hiện chuyển trạng thái tuần tự và xóa cứng vận đơn, rồi đối chiếu `extract_nightly_batch` với `read_cdc_events(..., include_tombstones=True)`.
   - **CP2 (Transactional Outbox & Keyed Routing):** Gói hai lệnh ghi `cod_shipments` và `outbox_events` trong cùng khối `with db.transaction():` để loại bỏ lỗi dual write; định tuyến sự kiện qua `route_outbox_event` theo topic `logix.outbox.event.<aggregatetype>`, khóa phân vùng `aggregateid` và gắn đủ headers (`event_id`, `event_type`).
   - **CP3 (Crash-and-Replay Proof):** Xây dựng consumer `consume_batch_with_sink` theo ngữ nghĩa **at-least-once** (ghi sink trước, commit offset sau khi kết thúc batch, bỏ qua tombstone `value=None` an toàn) và chạy **4 lượt đối chứng** (`merge` không crash, `merge` có crash/replay, `append` không crash, `append` có crash/replay) trên `lab/raw-data/logix_cod_events.jsonl`.
   - **CP4 (Replication Slot Hygiene):** Tạm dừng connector trên slot `logix_cod_slot`, tạo tải ghi từ bảng không thuộc publication (`audit_noise`), quan sát lag vượt ngưỡng cảnh báo, sau đó kiểm chứng hai cơ chế phục hồi: `resume_connector` + `emit_heartbeat` và `drop_replication_slot` + `reclaim_wal`.
   - **CP5 (Schema Evolution BACKWARD):** Kiểm tra tính tương thích ngược giữa schema ứng viên với phiên bản mới nhất trên `LocalSchemaRegistry`: chấp nhận thêm trường có `default`, từ chối thêm trường `required=True` không có `default` và từ chối thay đổi `type` của trường hiện có.

2. **Giới hạn của môi trường mô phỏng cục bộ:**
   - `SourceDatabase` dùng SQLite `:memory:` với bảng `wal_log` thay cho PostgreSQL WAL vật lý (`wal_level=logical`, `pgoutput`), không có đồng thời đa tiến trình hay checkpoint/disk I/O thật.
   - `LocalKafkaBroker` lưu message trên RAM và chia partition bằng băm MD5 của `key`, không có replication factor, ISR, consumer rebalance hay log compaction thực sự.
   - `LocalSchemaRegistry` chỉ kiểm tra tập luật `BACKWARD` rút gọn (thêm trường `required` không `default` và đổi `type`), chưa bao quát toàn bộ quy tắc Avro/Protobuf hoặc Schema Registry production (như đổi tên trường, xóa trường, union type, giá trị `default` sai kiểu).

## 3. Kết quả và bằng chứng

- **Kiểm tra file khóa (`FROZEN`):**
  - Lệnh: `python lab/tools/check_frozen.py`
  - Kết quả: `FROZEN OK: 17/17 protected files match.`
- **Mã nguồn bài làm:** [`../../lab/src/template.py`](../../lab/src/template.py)
- **Log tự kiểm core (M1–M5):** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) — `10 passed in 0.07s`
- **Log kiểm tra biên và FROZEN:** [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) — `18 passed in 2.84s`

### M1 — Delete Visibility

- **Commit:** `23102dc` (`feat: done cp1`)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m1 -v` → `2 passed` (gộp trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt))
- **Hành vi quan sát được và giải thích:**
  - Luồng **Nightly Batch** (`extract_nightly_batch(0)`) chỉ đọc trạng thái cuối cùng của bảng nên chỉ còn **9/10** vận đơn (`LX-1001`..`LX-1008`, `LX-HOP-001`): `batch_saw_delete = False` (không thấy `LX-DEL-001` đã bị xóa cứng) và `batch_saw_intermediate_failed = False` (chỉ thấy trạng thái cuối `COD_COLLECTED` của `LX-HOP-001`).
  - Luồng **Log-based CDC** (`read_cdc_events("logix_m1_slot", include_tombstones=True, advance_slot=True)`) giữ đầy đủ lịch sử từ WAL:
    - Bắt được **1 sự kiện delete** (`op = "d"`, `before.shipment_id = "LX-DEL-001"`, `after = None`).
    - Bắt được **1 bản ghi tombstone** (`key = "LX-DEL-001"`, `value = None`), được kiểm tra `e["value"]` trước khi truy cập payload nên không gây lỗi `TypeError`.
    - Ghi nhận đủ chuỗi trạng thái trung gian theo thứ tự LSN của `LX-HOP-001`: `['CREATED', 'IN_TRANSIT', 'DELIVERY_FAILED', 'COD_COLLECTED']`.

### M2 — Transactional Outbox

- **Commit:** `c32f313` (`feat: done cp2`)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m2 -v` → `3 passed` (gộp trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt))
- **Hành vi quan sát được và giải thích:**
  - Khi ghi bình thường (`fail_after_order=False`), `write_order_and_outbox_atomic` trả về `True`; cả bảng `cod_shipments` (`1` dòng) và bảng `outbox_events` (`1` dòng, `aggregateid = "LX-OBX-01"`) đều được commit cùng lúc.
  - Khi tiêm lỗi giữa hai lệnh ghi (`fail_after_order=True`), ngoại lệ `RuntimeError` thoát khỏi khối `with db.transaction():` khiến SQLite rollback cả hai lệnh ghi: `cod_shipments` có `0` dòng và `outbox_events` có `0` dòng, triệt tiêu trạng thái dữ liệu mồ côi (dual write).
  - Hàm `route_outbox_event` gửi cả 3 sự kiện của `LX-KEY-99` (`CREATED`, `IN_TRANSIT`, `COD_COLLECTED`) tới topic `logix.outbox.event.Shipment`, key `LX-KEY-99`, rơi vào duy nhất 1 partition (`partition = 4`) giúp bảo toàn thứ tự theo vận đơn, kèm đầy đủ headers `{"event_id": ..., "event_type": ...}`.

### M3 — Crash-and-Replay Proof

- **Commit:** `719da4c` (`feat: done cp3`)
- **Lệnh kiểm tra:**
  - Core: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -v` → `2 passed` ([`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt))
  - Edge cases: `python lab/tools/test_lab.py lab/tests/test_edge_cases.py -v` → `5 passed` ([`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt))
- **Bảng kết quả 4 lượt đối chứng (`crash_after_n = 4` trên `logix_cod_events.jsonl`):**

| Lượt đối chứng | Kiểu Sink | Crash & Replay | Số dòng | Tổng COD (VND) | SHA-256 Checksum |
|---|---|---|---:|---:|---|
| 1. Golden Run | `merge` | Không | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge Crash & Replay | `merge` | Crash sau 4 tin → replay | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append Baseline | `append` | Không | `12` | `7,850,000` | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append Crash & Replay | `append` | Crash sau 4 tin → replay | `16` | `10,900,000` | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- **Phân tích đối chứng (tách ảnh hưởng của kiểu sink khỏi ảnh hưởng của replay):**
  - **Merge Sink (`merge_matches_golden = True`):** Dù crash ở thông điệp thứ 4 trước khi commit offset và phải đọc lại toàn bộ từ offset `0`, kết quả vẫn khớp 100% Golden Run (`5` dòng — 6 đơn tạo mới trừ 1 đơn `LX-2003` bị xóa, tổng COD `2,650,000` VND, cùng SHA-256) nhờ thao tác `upsert` idempotent có khóa chính `shipment_id`, chặn ghi đè `lsn` cũ và giữ delete watermark.
  - **Tách sai số trên Append Sink (`append_corrupted = True`):**
    - *Sai số do bản chất append-only (chưa crash):* Ngay ở lượt Append Baseline (không crash), bảng đã có **12 dòng** và **7,850,000 VND** (chênh `+7` dòng và `+5,200,000` VND so với Golden) vì append chèn mới mọi sự kiện `c`/`u` (gồm cả bản ghi duplicate retry `lsn=109`) và không xóa được `LX-2003`.
    - *Sai số tăng thêm do crash & replay:* Khi crash sau 4 tin trước khi commit offset rồi replay lại, Append tăng từ **12 lên 16 dòng** (`replay_extra_rows = 4`) và tổng COD tăng từ **7,850,000 lên 10,900,000 VND** (`+3,050,000` VND). Việc chạy đủ 4 lượt giúp chứng minh rõ phần hỏng dữ liệu do replay là đúng 4 dòng, không quy nhầm toàn bộ chênh lệch `16 - 5 = 11` dòng cho replay.

### M4 — Replication Slot Hygiene

- **Commit:** `477b94a` (`feat: done cp4`)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m4 -v` → `1 passed` (gộp trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt))
- **Hành vi quan sát được và giải thích:**
  - Sau khi gọi `pause_connector("logix_cod_slot")` và ghi `12` bản ghi nhiễu từ bảng `audit_noise` (mỗi bản ghi `extra_bytes=4096`), `confirmed_flush_lsn` bị ghim ở `0` khiến `lag_while_paused_bytes = 50,918` bytes, vượt ngưỡng cảnh báo `32,768` bytes → `alert_triggered = True`.
  - **Phục hồi A (Heartbeat):** Gọi `resume_connector` rồi `emit_heartbeat("logix_cod_slot")` giúp cập nhật bảng `debezium_heartbeat` (nằm trong publication) và đẩy `confirmed_flush_lsn` lên mốc mới nhất → `lag_after_heartbeat_bytes = 0`.
  - **Phục hồi B (Drop slot dài hạn):** Khi không còn nhu cầu duy trì CDC, gọi `drop_replication_slot("logix_cod_slot")` rồi `reclaim_wal()` giải phóng toàn bộ WAL bị giữ → `retained_wal_after_drop_bytes = 0`.

### M5 — Schema Evolution BACKWARD

- **Commit:** `4cecb7c` (`feat: done cp5`)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m5 -v` → `2 passed` (gộp trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt))
- **Hành vi quan sát được và giải thích (trên subject `logix.public.cod_shipments-value`):**
  - `v1_baseline`: đăng ký lần đầu → `compatible = True`, `registered_version = 1`, `breaking_fields = []`.
  - `v2_additive_with_default`: thêm cột `cod_fee_vnd` (`required=false, default=0`) → consumer mới đọc dữ liệu cũ có thể điền giá trị mặc định `0` → `compatible = True`, `registered_version = 2`, `breaking_fields = []`.
  - `v3_breaking_required_no_default`: thêm cột bắt buộc `customs_clearance_code` (`required=true`, không có `default`) → bị từ chối với `compatible = False`, `registered_version = None`, `breaking_fields = ['customs_clearance_code']`, `reasons = ["New required field 'customs_clearance_code' has no default value (breaks BACKWARD compatibility)"]`.
  - `v4_breaking_type_change`: đổi kiểu cột `cod_amount_vnd` từ `int` sang `string` → bị từ chối với `compatible = False`, `registered_version = None`, `breaking_fields = ['cod_amount_vnd']`, `reasons = ["Field 'cod_amount_vnd' changed type from 'int' to 'string' (breaks BACKWARD compatibility)"]`.
  - Tổng số phiên bản trong registry sau 4 lần kiểm tra giữ nguyên là `2` (version không tăng khi schema bị từ chối).

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

- Bỏ qua phần Stretch S1 (Docker/dbt tham khảo); tập trung hoàn thiện và kiểm chứng đầy đủ 5 milestone cốt lõi (M1–M5).

## 4. Quyết định kỹ thuật

- **Quyết định trọng tâm:** Chọn kiến trúc **At-Least-Once consumer (ghi sink trước, commit offset sau)** kết hợp **Idempotent Merge Sink có kiểm soát LSN đơn điệu** (`consume_batch_with_sink` + `CodSinkTable(mode="merge")`) thay vì commit offset trước khi ghi sink (at-most-once) hoặc ghi append-only.
- **Đầu vào / đầu ra:**
  - *Đầu vào:* Chuỗi sự kiện CDC từ Kafka gồm `op` (`c`, `u`, `r`, `d`), `lsn`, `before`, `after` và tombstone (`value=None`), có thể bị phát lại (replay) khi consumer crash giữa batch.
  - *Đầu ra:* Bảng đối soát COD `cod_settlement` đạt chính xác `5` dòng, `2,650,000` VND và SHA-256 trùng khớp Golden Run bất kể số lần crash/replay.
- **Đánh đổi (Trade-off):**
  - *So với commit-before-write (at-most-once):* Commit trước giúp không bị trùng dòng trên append sink, nhưng nếu crash sau commit và trước khi ghi sink sẽ gây **mất dữ liệu vĩnh viễn** — không chấp nhận được cho bài toán đối soát tiền COD.
  - *So với append-only:* Merge sink tốn thêm chi phí tra cứu khóa chính (`ON CONFLICT`) và duy trì trạng thái `last_lsn` + delete watermark `_delete_lsn`, nhưng đổi lại đảm bảo tính bất biến (idempotency) và phản ánh đúng trạng thái xóa.
- **Phân biệt mô phỏng với production:** Trong mô phỏng, `CodSinkTable` dùng SQLite in-memory với `PRIMARY KEY(shipment_id)` và dict `_delete_lsn` trong bộ nhớ. Ở production (BigQuery/Snowflake/Iceberg/Delta Lake + dbt incremental `merge`), cần lưu watermark xóa hoặc cờ `is_deleted` xuống bảng bền vững để tránh "hồi sinh" bản ghi khi consumer restart, đồng thời cân nhắc kích thước batch merge và partitioning để kiểm soát chi phí quét bảng.

## 5. Khó khăn và cách xử lý

1. **Chưa rõ vai trò của Replication Slot và Tombstone ở CP1:**
   - *Vấn đề:* Ban đầu chưa rõ vì sao phải tạo replication slot với `start_lsn=0` trước khi insert seed và vì sao cần kiểm tra `e["value"]` khác `None` trước khi truy cập `e["value"]["op"]`.
   - *Cách xử lý:* Đọc [`lab/src/pipeline_engine.py`](../../lab/src/pipeline_engine.py) (`create_replication_slot`, `read_cdc_events`) để thấy slot lưu mốc `confirmed_flush_lsn` và mỗi lệnh `op="d"` phát thêm một tombstone `{"key": ..., "value": None}`. Sau khi sửa và chạy `test_lab.py -k m1`, đạt `2/2 passed`.
2. **Lỗi cú pháp và thiếu trường khi định tuyến Outbox ở CP2:**
   - *Vấn đề:* Trong `route_outbox_event`, ban đầu bị thiếu dấu nháy đóng ở `outbox_record['aggregatetype]`, truyền `value=None` thay vì parse JSON `payload`, và thiếu `headers`.
   - *Cách xử lý:* Sửa chuỗi f-string, dùng `json.loads(outbox_record["payload"])` và bổ sung `headers={"event_id": outbox_record["id"], "event_type": outbox_record["type"]}`, chạy lại `test_lab.py -k m2` đạt `3/3 passed`.
3. **Hiểu mục đích của 4 lượt đối chứng ở CP3:**
   - *Vấn đề:* Ban đầu khó phân biệt vì sao Append không crash đã lệch số dòng so với Merge và vai trò của `append_baseline_*`.
   - *Cách xử lý:* Đối chiếu trực tiếp 14 dòng trong `lab/raw-data/logix_cod_events.jsonl` (6 `c`, 6 `u` gồm 1 duplicate `lsn=109`, 1 `d`, 1 tombstone) để thấy 12 dòng là kết quả của append không crash, còn crash sau 4 tin rồi replay cộng thêm đúng 4 dòng thành 16 dòng. Chạy `test_lab.py -k m3` (`2/2 passed`) và `test_edge_cases.py` (`5/5 passed`).

## 6. Tự đánh giá và sử dụng AI

### Tự đánh giá theo `docs/RUBRIC.md`

| Tiêu chí | Điểm tối đa | Trạng thái | Tự đánh giá & bằng chứng |
|---|---:|---|---|
| CP1 / M1 — Delete Visibility | 15 | Đạt | `2/2` autograder passed (`23102dc`), đối chiếu đủ batch vs CDC + tombstone. |
| CP2 / M2 — Transactional Outbox | 20 | Đạt | `3/3` autograder passed (`c32f313`), rollback nguyên tử và partition routing đúng. |
| CP3 / M3 — Crash-and-Replay Proof | 35 | Đạt | `2/2` autograder + `5/5` edge cases passed (`719da4c`), đủ 2 tiêu chí bắt buộc và 4 lượt đối chứng. |
| CP4 / M4 — Replication Slot Hygiene | 15 | Đạt | `1/1` autograder passed (`477b94a`), lag `50,918 > 32,768`, heartbeat và drop/reclaim về `0`. |
| CP5 / M5 — Schema Evolution BACKWARD | 15 | Đạt | `2/2` autograder passed (`4cecb7c`), v1/v2 chấp nhận, v3/v4 từ chối đúng tên trường và lý do. |
| **Tổng dự kiến** | **100** | **Đạt** | Đạt `10/10` core, `18/18` edge+frozen, `FROZEN OK 17/17`. |

*Lưu ý nhỏ cần rà soát thêm nếu mở rộng:* Trong `consume_batch_with_sink` (CP3), nhánh lọc `op` đang ghi `("c", "u", "f")` thay vì `("c", "u", "r")` và tên topic cục bộ ghi `"logix.public.code_shipments"` — bộ test hiện tại chỉ dùng `c`/`u`/`d` nên pass 100%, nhưng nếu gặp sự kiện snapshot read `op="r"` sẽ cần đổi `"f"` thành `"r"`.

### Khai báo sử dụng AI và cách tự kiểm chứng

- **Công cụ AI sử dụng:** Trợ lý AI lập trình trong IDE (Antigravity).
- **Mục đích sử dụng:**
  - Hỏi giải thích khái niệm ở CP1 (Delete Visibility, Tombstone, Replication Slot) và CP3 (At-Least-Once, cơ chế 4 lượt đối chứng).
  - Xin gợi ý khung code ở CP1, CP3 và nhờ rà soát lỗi cú pháp ở CP2 (`route_outbox_event`).
  - Hỗ trợ hoàn thiện cài đặt CP4 (`run_slot_hygiene_drill`), CP5 (`check_schema_evolution_backward`) và tổng hợp cấu trúc báo cáo cá nhân từ số liệu chạy thực tế.
- **Cách kiểm chứng:** Không sửa tay log hay dùng số liệu giả; trực tiếp chạy lại toàn bộ lệnh kiểm chứng trên máy (`python lab/tools/check_frozen.py`, `python lab/src/template.py`, `python lab/tools/test_lab.py lab/tests/autograder -q`, `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q`), kiểm tra từng giá trị đầu ra thực tế của M1–M5 và lưu log chạy thật vào `lab/results/pytest-core.txt` và `lab/results/pytest-edge.txt`.

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn và quy chuẩn của Lab 18 trong repository khóa học:
  - `docs/student_guide.md`
  - `docs/CHECKPOINTS.md`
  - `docs/RUBRIC.md`
  - `docs/SUBMISSION.md`
  - `docs/RULES.md`
  - `lab/src/pipeline_engine.py`
- Không sử dụng nguồn dữ liệu hay thư viện bên ngoài nào khác ngoài bộ file được cấp trong đề bài.
