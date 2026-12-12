"""段文件顺序扫页（支持逐页流式，避免整段驻留内存）。"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

from walseg.wal.constants import PAGE_SIZE
from walseg.wal.page_codec import PageCodecError, WalPage, decode_page, summarize_records


@dataclass(slots=True)
class PageScanRow:
    index: int
    offset: int
    ok: bool
    code: str | None
    page: WalPage | None


def iter_page_rows(data: bytes, strict_crc: bool = True) -> Iterator[PageScanRow]:
    """逐页产出扫描行；调用方处理完即弃，不保留整段副本。"""
    usable = len(data) - (len(data) % PAGE_SIZE)
    for index, offset in enumerate(range(0, usable, PAGE_SIZE)):
        chunk = data[offset : offset + PAGE_SIZE]
        try:
            page = decode_page(chunk, strict_crc=strict_crc)
            yield PageScanRow(index=index, offset=offset, ok=True, code=None, page=page)
        except PageCodecError as exc:
            yield PageScanRow(index=index, offset=offset, ok=False, code=exc.code, page=None)


def scan_segment_bytes(data: bytes, strict_crc: bool = True) -> list[PageScanRow]:
    return list(iter_page_rows(data, strict_crc=strict_crc))


def scan_segment_file(path: Path, strict_crc: bool = True) -> list[PageScanRow]:
    return scan_segment_bytes(path.read_bytes(), strict_crc=strict_crc)


def scan_to_api(rows: list[PageScanRow], epoch_high_water: int | None = None) -> list[dict]:
    """把扫描行转 API；给定段卷时间戳高水位时，回拨页标注 EPOCH_REWIND。"""
    payload: list[dict] = []
    for row in rows:
        if row.ok and row.page is not None:
            header = row.page.header
            rewind = epoch_high_water is not None and header.epoch < epoch_high_water
            payload.append(
                {
                    "index": row.index,
                    "offset": row.offset,
                    "ok": not rewind,
                    "page_type": header.page_type,
                    "epoch": header.epoch,
                    "lsn": header.lsn,
                    "flags": header.flags,
                    "crc_ok": row.page.crc_ok,
                    "clock_state": "rewind" if rewind else "monotonic",
                    "error_code": "EPOCH_REWIND" if rewind else None,
                    "records": summarize_records(row.page.records),
                }
            )
        else:
            payload.append(
                {
                    "index": row.index,
                    "offset": row.offset,
                    "ok": False,
                    "clock_state": "unreadable",
                    "error_code": row.code,
                }
            )
    return payload
