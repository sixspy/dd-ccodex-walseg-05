# WAL 段实验室 · walseg

## 所属领域

- **领域**：系统与存储
- **子方向**：畸形字节流对抗编解码
- **场景**：数据库 WAL 段文件（512 字节定长页、TLV 变长记录、页脚 CRC）

## 一键起栈

```bash
docker compose up -d --build
```

浏览器访问 `http://127.0.0.1:15415/`。

环境变量：`WALSEG_DB` 默认 `data/walseg.sqlite`（容器内为 `/data/walseg.sqlite`）。

## 开发自检

```bash
set PYTHONPATH=backend
set WALSEG_DB=data/walseg.sqlite
set WALSEG_FIXTURES=fixtures
uvicorn walseg.app:app --port 15411
pytest -q
python scripts/count_loc.py
```

## 登录

- 账号：`walseg01`
- 密码：`walseg01`

## 主链路

段卷列表 → 字节投喂 → TLV 解码预览 → 回放日志册。页级畸形由编解码层拒收或隔离，正式段与隔离廊分册记账。

## 倒拨时钟回绕段口径（walseg-05）

主链路：**时间戳回绕禁当新段升格**。一次投喂在单个 `BEGIN IMMEDIATE` 事务内逐页流式解码，页头 `epoch`
早于本卷时间戳高水位即判为回绕段，按已锁定的段卷口径处置（口径锁定后不可改口）：

- `hold_quarantine`（乙路径 · 默认）：原始字节持久化进隔离廊争议版本（`dispute_state=pending`），
  正式段卷零增；值班核实新纪元后经 `POST /api/ingest/promote/{id}` 派生新时间戳版本、重过全量解码、
  以**新段号**单独落正式卷，既有段页永不覆写。
- `drop`（甲路径 · 可选）：整页无状态丢弃，正式段卷零增，隔离廊不留旧页副本。

三面（单调时间窗面、正式段卷面、段号前进标）由 `GET /api/volumes/{vol_key}/settlement` 同源校验，
缺任何一面即判假绿、不报完工。`GET /api/clock/{vol_key}` 查看口径，`POST /api/clock/{vol_key}/policy` 锁定口径。

复现样本：`fixtures/pages/ws_epw_05.bin`（段样本 WS-EPW-05，页头 epoch 由 100 倒拨到 7，旧载荷字节原样保留）。

压测：`tests/test_epoch_rewind_stress.py` 高频回绕流下内存尖峰须落在 `WALSEG_INGEST_MEM_BUDGET_BYTES`
（默认 64 MiB）内且进程零崩溃；`WALSEG_MAX_UPLOAD_BYTES`（默认 8 MiB）限制单次投喂体积。

