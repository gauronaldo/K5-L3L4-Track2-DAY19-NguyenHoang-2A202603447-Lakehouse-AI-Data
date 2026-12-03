# Báo cáo cá nhân — Lab 19: Lakehouse và quản lý dữ liệu AI có phiên bản

## 1. Thông tin

- Họ và tên: Nguyễn Hoàng
- MSSV: 2A202603447
- Lớp: K5 · L3/L4 · Track2 · Day19
- Repo bài nộp: `K5-L3L4-Track2-DAY19-NguyenHoang-2A202603447-Lakehouse-AI-Data`
- Commit được nộp: code hoàn chỉnh tại `86ba0ec`, log và manifest tại `3263e75`; báo cáo ở commit cuối cùng trên nhánh `main`.
- Môi trường: Python 3.11.9, Windows 11 Pro (10.0.26200), venv `.venv`; numpy 2.0.2, pytest 8.4.2 (đúng `lab/config/requirements.txt`).

## 2. Tóm tắt cách làm

Toàn bộ phần làm bài nằm trong [lab/src/template.py](../../lab/src/template.py); engine, raw-data và test giữ nguyên (`FROZEN OK: 17/17 protected files match.`). Mình thêm ba helper nhỏ để các drill dùng chung: `_resolve_base_dir` (dùng thư mục được truyền vào hoặc tạo thư mục tạm), `_load_chunks` (đọc corpus và gắn `chunk_hash = compute_chunk_hash(text)`), `_text_of` (lấy text theo `chunk_id`).

- **Run manifest + time travel (M1):** ghim `snapshot_id` của v1 cùng `model_id`, `dimension`, `prompt_version`, `index_version` vào `run_manifest.json`, cập nhật v2, rồi đọc lại manifest **từ đĩa** để đọc snapshot cũ.
- **Direct path vs catalog (M2):** đọc bằng `DirectPathTableReader`, thử ghi để thấy `PermissionError`, sau đó ghi qua `LocalIcebergCatalog`.
- **Xóa logic/vật lý (M3):** chunk thu hồi được append ở commit riêng để có file riêng, rồi theo dõi file đó qua ba pha delete → expire → orphan cleanup.
- **Re-embed theo hash (M4):** chỉ gọi embedder khi khóa `(chunk_hash, model_id, dimension)` chưa có, và giữ toàn bộ hàng vector cũ.
- **Partition pruning (M5):** bảng có `bucket(4, depot_id)` + `truncate(2, region)`, mỗi bưu cục một data file.
- **Stretch S1:** nâng bảng v2 → v3 và xóa qua sidecar JSON mô phỏng deletion vector.

Đã hoàn thành CP0–CP5 và S1.

**Giới hạn mô phỏng:** engine lưu metadata/manifest bằng JSON và dữ liệu bằng JSONL, chỉ mô phỏng khái niệm Iceberg v2/v3 — không phải bảng Iceberg/Puffin chuẩn để DuckDB hay Spark mở trực tiếp. `DeterministicMrlEmbedder` sinh vector từ hash của token để đếm số lần gọi, không phải embedding ngữ nghĩa của Qwen. Bucket dùng MD5 nên giá trị bucket khác với Iceberg production (Murmur3).

## 3. Kết quả và bằng chứng

Log chạy thật trong [lab/results](../../lab/results):

| File | Lệnh | Kết quả |
|---|---|---|
| [pytest-core.txt](../../lab/results/pytest-core.txt) | `python lab/tools/test_lab.py lab/tests/autograder -q -m "not stretch"` | `8 passed, 2 deselected` |
| [pytest-edge.txt](../../lab/results/pytest-edge.txt) | `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q` | `20 passed` |
| [pytest-stretch.txt](../../lab/results/pytest-stretch.txt) | `python lab/tools/test_lab.py lab/tests/autograder -m stretch -q` | `2 passed, 8 deselected` |
| [run_manifest.json](../../lab/results/run_manifest.json) | lệnh sao chép manifest trong `docs/student_guide.md` | manifest do M1 tạo |

Smoke `python lab/src/template.py` chạy sạch:

```text
[M1 Time Travel]        read_did_not_rollback=True
[M2 Direct vs Catalog]  direct_write_blocked=True
[M3 Delete-Still-There] exists_after_delete=True | exists_after_purge=False
[M4 Hash Re-Embed]      initial=8 | incremental=2
[M5 Partition Pruning]  files_pruned=3
[S1 Iceberg v2 -> v3]   format_version=3
```

### M1 — Time Travel và Run Manifest

Commit `08a294b`. Kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` → 2 passed.

Kết quả quan sát: `snap_v1 = 1001`, `snap_v2 = 1002`. Manifest trên đĩa ghim `snapshot_id: 1001`, `model_id: Qwen3-Embedding-0.6B-LocalZeroKey`, `dimension: 64`, `prompt_version: ops-assistant-v2.3`, `index_version: cosine-mrl64-v1`. Đọc snapshot 1001 cho text `CHUNK-COD-01A` là *"…Phi dich vu COD ap dung la **1.5%** gia tri don hang…"*, còn latest là *"…cap nhat thanh **2.0%**…"*. Sau khi đọc snapshot cũ, `current_snapshot_id` vẫn là 1002 (`read_did_not_rollback=True`), và có đủ 8 `chunk_hash` của đầu vào index lịch sử.

Giải thích: snapshot là một phiên bản bất biến; `read_rows(snapshot_id=...)` chỉ chọn manifest-list của snapshot đó để đọc, không ghi metadata mới nên con trỏ catalog không đổi. Muốn quay về v1 thật sự phải gọi `rollback_to_snapshot`, và đó là một commit riêng (edge test `test_explicit_rollback_creates_separate_catalog_commit` cũng kiểm điều này). Manifest phải ghim đủ model/dimension/prompt/index vì chỉ có snapshot thì chưa tái lập được câu trả lời: cùng dữ liệu nhưng khác model hay prompt vẫn ra kết quả khác.

### M2 — Direct Path và Catalog

Commit `334604f`. Kiểm tra: `-k m2` → 1 passed.

`DirectPathTableReader(table.metadata_path)` đọc được 8 dòng; `write_rows` ném `PermissionError` nên `direct_write_blocked=True`. Qua `catalog.load_table(...)`, append thêm `CHUNK-OPS-05A` → đọc lại 9 dòng, snapshot mới lớn hơn snapshot trước và là `current_snapshot_id` (`catalog_snapshot_advanced=True`).

Giải thích: direct path chỉ biết một file metadata cố định, không có con trỏ để swap nên không có cách commit an toàn. Catalog giữ con trỏ + version; mỗi commit ghi file metadata mới rồi compare-and-swap con trỏ dưới khóa writer, writer đến sau với version cũ sẽ bị từ chối (`Optimistic concurrency conflict`). Hệ quả thực tế: reader direct path có thể đọc metadata cũ nếu giữ đường dẫn cũ sau khi bảng đã có commit mới.

### M3 — Delete-But-Still-There

Commit `a50526a`. Kiểm tra: `-k m3` → 2 passed.

| Pha | Latest có `CHUNK-RECALL-01`? | Đọc snapshot trước delete | File `recall_file` trên đĩa |
|---|---|---|---|
| Sau `logical_delete` | Không | Có | Còn |
| Sau `expire_snapshots(keep_last=1)` | Không | `KeyError` (không đọc được) | **Vẫn còn** |
| Sau `remove_orphan_files()` | Không | — | Mất; danh sách xóa gồm `data/part-<uuid>.jsonl` của chunk thu hồi |

Giải thích: delete ở v2 chỉ tạo snapshot mới không tham chiếu manifest của file thu hồi — file và snapshot cũ vẫn còn, nên dữ liệu "đã xóa" vẫn đọc được bằng time travel. `expire_snapshots` chỉ gỡ snapshot cũ khỏi metadata hiện hành. Chỉ khi `remove_orphan_files` quét thấy file không còn snapshot sống nào tham chiếu thì file mới bị unlink. Với dữ liệu thu hồi pháp lý (danh sách số điện thoại nội bộ trong chunk này), phải chạy đủ cả hai bước mới coi là đã xóa vật lý. Lưu ý: file metadata/manifest cũ vẫn còn trong `metadata/` vì `remove_orphan_files` của engine chỉ quét `data/` và `puffin/`.

### M4 — Hash-Keyed Incremental Re-Embed

Commit `ad18e56`. Kiểm tra: `-k m4` → 2 passed.

Kết quả `run_hash_keyed_reembed_drill()`: `initial_embed_calls=8`, `incremental_embed_calls=2`, `cutover_dim128_calls=8`, `total_embedding_rows=18`, `has_both_dim64_and_dim128=True`.

Giải thích: v2 chỉ đổi text của `CHUNK-COD-01A` và `CHUNK-COD-01B`, nên chỉ 2 hash mới → 2 lần gọi. Khi chuyển 64d → 128d, khóa có thêm `dimension` nên cả 8 chunk đều là khóa mới → 8 lần gọi. Tổng 8 + 2 + 8 = 18 hàng vì hàm bắt đầu từ `list(existing_embeddings)` chứ không tạo danh sách rỗng; nhờ vậy index 64d cũ vẫn phục vụ được trong lúc index 128d đang dựng. Hai vector v1 cũ của COD (64d) vẫn còn trong danh sách — muốn dọn chúng cần một bước GC riêng sau khi không còn manifest nào ghim snapshot v1.

### M5 — Partition Pruning

Commit `8fe7e49`. Kiểm tra: `-k m5` → 1 passed.

Kết quả: `total_files=4`, `files_scanned=1`, `files_pruned=3`, `matched_chunk_ids=['CHUNK-COD-01A', 'CHUNK-COD-01B']`.

Giải thích bằng giá trị bucket mình in ra (`bucket_transform(depot, 4)`): HN-CG → 1, HN-DD → 0, SG-Q1 → 0, DN-HC → 3. File HN-DD có cùng tiền tố `HN` nhưng khác bucket nên bị loại; SG-Q1 trùng bucket 0 với HN-DD nhưng khác tiền tố `SG`; DN-HC khác cả hai. Chỉ file HN-CG được đọc. Hai điều kiện bổ sung cho nhau: chỉ lọc theo region `HN` thì vẫn phải đọc 2 file.

### Stretch S1: v2→v3 (tùy chọn, +5)

Commit `86ba0ec`. Kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -m stretch -q` → 2 passed, log ở [pytest-stretch.txt](../../lab/results/pytest-stretch.txt).

Kết quả: `format_version_after_upgrade=3`; đọc `snap_v2` được 8 dòng, `snap_v3` được 7 dòng (mất `CHUNK-SLA-04B`); có file `puffin/dv-*.json`; mọi dòng đều có `_row_id`. Sidecar ghi `referenced_data_file` và `deleted_row_ids`, lúc đọc engine bỏ các dòng có `_row_id` trong danh sách — data file gốc không bị viết lại, nên snapshot v2 vẫn đọc đủ 8 dòng. Đây là JSON mô phỏng vai trò deletion vector, không phải file Puffin nhị phân chuẩn.

## 4. Quyết định kỹ thuật

**Khóa embedding là `(chunk_hash, model_id, dimension)` thay vì `chunk_id`.**

- Đầu vào: danh sách chunk (đã có `chunk_hash`) và danh sách embedding hiện có. Đầu ra: danh sách cũ + hàng mới cho các khóa chưa có.
- Nếu khóa theo `chunk_id`, bản sửa nội dung COD 1.5% → 2.0% sẽ không được embed lại (vector cũ bị dùng cho text mới — đúng loại lỗi trợ lý trả lời sai chính sách). Nếu bỏ `dimension`/`model_id` khỏi khóa, cutover 128d sẽ bị bỏ qua hoặc ghi đè vector 64d.
- Đánh đổi: giữ song song nhiều phiên bản vector làm tăng dung lượng (18 hàng cho 8 chunk) và cần bước dọn dẹp riêng. Mình chấp nhận vì cutover không gây gián đoạn và vector nào cũng truy được về đúng nội dung + cấu hình đã tạo ra nó.
- Production vs. mô phỏng: production sẽ lưu bảng embedding trong lakehouse/vector DB với batch embed; ở đây chỉ là list trong bộ nhớ và embedder là test double đếm số lần gọi.

Một quyết định nhỏ khác ở M1: đọc lại manifest bằng `json.loads(manifest_path.read_text())` thay vì dùng dict vừa tạo, để chứng minh file trên đĩa đủ thông tin tái lập mà không phụ thuộc trạng thái trong bộ nhớ.

## 5. Khó khăn và cách xử lý

- **Test lỗi ở bước setup do quyền thư mục tạm.** Lần chạy đầu, 5 test dùng `tmp_path` báo `ERROR` với `PermissionError: [WinError 5] Access is denied: '...\AppData\Local\Temp\pytest-of-ADMIN'` — lỗi của môi trường Windows, không liên quan code (smoke dùng `tempfile` vẫn chạy). Tái hiện: chạy autograder với TEMP mặc định. Xử lý: đặt biến môi trường `TEMP`/`TMP` sang một thư mục tạm khác mà mình có quyền ghi trước khi chạy pytest; không sửa test hay `conftest.py`. Sau đó các test chuyển sang lỗi đúng do TODO, rồi đạt sau khi làm từng milestone.
- **Hiểu vì sao file vẫn còn sau expire (M3).** Ban đầu mình nghĩ `expire_snapshots` sẽ xóa luôn file. Đọc `remove_orphan_files` trong engine mới thấy file chỉ bị xóa khi không còn snapshot sống tham chiếu, nên đã kiểm `recall_file.exists()` ở cả ba pha.
- **M5 cần đúng một file cho mỗi bưu cục.** Nếu append cả 8 chunk một lần thì chỉ có 1 file và không pruning được gì; nhóm theo `depot_id` trước khi append thì có 4 file với partition summary riêng.

## 6. Tự đánh giá và sử dụng AI

| Tiêu chí (docs/RUBRIC.md) | Điểm tối đa | Tự đánh giá | Bằng chứng |
|---|---:|---|---|
| CP1 / M1 | 25 | Đạt | 2/2 test M1, `run_manifest.json`, mục M1 |
| CP2 / M2 | 10 | Đạt | 1/1 test M2, mục M2 |
| CP3 / M3 | 25 | Đạt | 2/2 test M3, mục M3 |
| CP4 / M4 | 25 | Đạt | 2/2 test M4, mục M4 |
| CP5 / M5 | 15 | Đạt | 1/1 test M5, mục M5 |
| **Core** | **100** | **100/100** | `pytest-core.txt`: 8 passed |
| S1 (bonus) | +5 | Đạt | `pytest-stretch.txt`: 2 passed |

M1, M3, M4 đều đạt điều kiện bắt buộc. Không có mục nào chưa đạt.

**Sử dụng AI:** có dùng trợ lý AI (Claude) để hỏi về cách engine xử lý expire/orphan cleanup, rà soát code và góp ý trình bày báo cáo. Mình tự kiểm chứng bằng smoke run, chạy test theo từng milestone, in giá trị trung gian (snapshot id, bucket của từng bưu cục, danh sách file orphan) và đối chiếu với code trong `lakehouse_engine.py`. Log trong `lab/results` là output chạy thật, không sửa tay.

## 7. Tài liệu tham khảo

- Tài liệu trong repo: `docs/student_guide.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `docs/references/README.md`, `docs/references/duckdb/iceberg_duckdb_reference.sql`.
- Mã nguồn engine được cấp: `lab/src/lakehouse_engine.py`.
- Apache Iceberg Table Spec (snapshot, manifest list, delete files, deletion vector, row lineage): https://iceberg.apache.org/spec/
- Apache Iceberg — Maintenance (expire snapshots, remove orphan files): https://iceberg.apache.org/docs/latest/maintenance/
