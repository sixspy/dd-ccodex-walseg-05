"""投喂作业：扫页、回绕口闸、记账、隔离。

主链路（walseg-05）：**时间戳回绕禁当新段升格**。

一次投喂 = 一个 ``BEGIN IMMEDIATE`` 事务：
  - 逐页流式解码，任何一页都不整段驻留；
  - 页头 epoch 早于本卷时间戳高水位 => 回绕段，按已锁定口径处置：
      乙路径 hold_quarantine：原始字节进隔离廊争议版本，正式卷零增；
      甲路径 drop：整页无状态丢弃，正式卷零增、隔离廊无副本；
  - 非回绕好页才净增 ``used_pages``、写新 ``segment_files`` 条目；
  - 作业行 / 隔离行 / 段文件 / 用量 / 日志同事务提交，不存在只落一半的假绿。
"""

from __future__ import annotations

import secrets
import sqlite3
from dataclasses import dataclass, field

from walseg.ingest.validators import validate_byte_length, validate_quota
from walseg.store.clock_policy import POLICY_HOLD, VolumeClockRepo
from walseg.store.repos import (
    IngestRepo,
    JournalRepo,
    QuarantineRepo,
    SegmentRepo,
    VolumeRepo,
)
from walseg.store.sqlite_store import SqliteStore
from walseg.wal.page_codec import summarize_records
from walseg.wal.segment_scan import iter_page_rows


@dataclass(slots=True)
class IngestOutcome:
    job_key: str
    good_pages: int
    bad_pages: int
    state: str
    rewound_pages: int = 0
    dropped_pages: int = 0
    formal_pages: int = 0
    formal_seg_no: int | None = None
    epoch_high_water: int | None = None
    clock_policy: str = POLICY_HOLD


@dataclass(slots=True)
class PromotionOutcome:
    quarantine_id: int
    seg_no: int
    epoch: int
    page_count: int
    job_key: str


@dataclass(slots=True)
class _PageAccumulator:
    good: int = 0
    bad: int = 0
    rewound: int = 0
    dropped: int = 0
    formal: int = 0
    max_epoch: int = 0
    max_lsn: int = 0
    seen_epochs: set[int] = field(default_factory=set)


class IngestError(ValueError):
    pass


class IngestPipeline:
    def __init__(self, store: SqliteStore) -> None:
        self.store = store
        self.jobs = IngestRepo(store)
        self.volumes = VolumeRepo(store)
        self.segments = SegmentRepo(store)
        self.journal = JournalRepo(store)
        self.quarantine = QuarantineRepo(store)
        self.clock = VolumeClockRepo(store)

    # ------------------------------------------------------------------ ingest
    def run(
        self,
        operator_id: int,
        vol_key: str,
        source_name: str,
        raw: bytes,
        strict_crc: bool = True,
    ) -> IngestOutcome:
        ok_len, msg = validate_byte_length(raw)
        if not ok_len:
            raise IngestError(msg)
        job_key = f"ing-{secrets.token_hex(6)}"
        with self.store.transaction() as conn:
            volume = self.volumes.by_key(vol_key, conn)
            if volume is None:
                raise IngestError("段卷不存在")
            volume_id = int(volume["id"])
            clock = self.clock.ensure(volume_id, conn)
            high_water = self._reconcile_high_water(volume_id, clock, conn)
            policy = clock.policy

            job_id = self.jobs.create_job(job_key, operator_id, volume_id, source_name, conn)
            acc = _PageAccumulator()

            for row in iter_page_rows(raw, strict_crc=strict_crc):
                if row.ok and row.page is not None:
                    self._handle_good_page(
                        conn, volume_id, job_id, source_name, policy, high_water, acc, row, raw
                    )
                else:
                    self._handle_bad_page(conn, volume_id, job_id, source_name, acc, row, raw)

            self._enforce_formal_quota(volume, acc)
            formal_seg_no = self._settle_formal(volume_id, source_name, len(raw), acc, high_water, conn)
            self._settle_job(volume_id, job_id, job_key, source_name, len(raw), acc, formal_seg_no, policy, conn)
            final_hw = self.clock.ensure(volume_id, conn).epoch_high_water

        reject_like = acc.bad + acc.rewound + acc.dropped
        return IngestOutcome(
            job_key=job_key,
            good_pages=acc.good,
            bad_pages=acc.bad,
            state="done" if reject_like == 0 else "done_with_rejects",
            rewound_pages=acc.rewound,
            dropped_pages=acc.dropped,
            formal_pages=acc.formal,
            formal_seg_no=formal_seg_no,
            epoch_high_water=final_hw,
            clock_policy=policy,
        )

    def _enforce_formal_quota(self, volume, acc: _PageAccumulator) -> None:
        """只为正式净增计配额：回绕/丢弃/坏页不占正式配额。"""
        ok, msg = validate_quota(int(volume["used_pages"]), int(volume["quota_pages"]), acc.formal)
        if not ok:
            raise IngestError(msg)

    # --------------------------------------------------------------- one page
    def _handle_good_page(
        self,
        conn: sqlite3.Connection,
        volume_id: int,
        job_id: int,
        source_name: str,
        policy: str,
        high_water: int | None,
        acc: _PageAccumulator,
        row,
        raw: bytes,
    ) -> None:
        page = row.page
        header = page.header
        if high_water is not None and header.epoch < high_water:
            # 倒拨时钟回绕段：绝不升格为正式新段。
            if policy == POLICY_HOLD:
                acc.rewound += 1
                self.quarantine.add(
                    volume_id,
                    row.index,
                    "EPOCH_REWIND",
                    page.raw.hex(),
                    conn,
                    job_id=job_id,
                    source_name=source_name,
                    page_epoch=header.epoch,
                    page_lsn=header.lsn,
                )
                self.jobs.add_page_row(
                    job_id, row.index, header.lsn, "quarantine", "EPOCH_REWIND", [], conn
                )
            else:  # drop
                acc.dropped += 1
                self.jobs.add_page_row(
                    job_id, row.index, header.lsn, "drop", "EPOCH_REWIND", [], conn
                )
            return

        acc.good += 1
        acc.formal += 1
        acc.max_epoch = max(acc.max_epoch, header.epoch)
        acc.max_lsn = max(acc.max_lsn, header.lsn)
        acc.seen_epochs.add(header.epoch)
        preview = summarize_records(page.records)
        self.jobs.add_page_row(job_id, row.index, header.lsn, "accept", None, preview, conn)

    def _handle_bad_page(
        self,
        conn: sqlite3.Connection,
        volume_id: int,
        job_id: int,
        source_name: str,
        acc: _PageAccumulator,
        row,
        raw: bytes,
    ) -> None:
        acc.bad += 1
        code = row.code or "UNKNOWN"
        self.jobs.add_page_row(job_id, row.index, None, "reject", code, [], conn)
        chunk = raw[row.offset : row.offset + 512]
        self.quarantine.add(
            volume_id,
            row.index,
            code,
            chunk.hex(),
            conn,
            job_id=job_id,
            source_name=source_name,
        )

    # ---------------------------------------------------------------- settle
    def _reconcile_high_water(self, volume_id: int, clock, conn: sqlite3.Connection) -> int | None:
        """高水位须与既有正式段/隔离口径同源，缺基线时从段文件回填。"""
        if clock.epoch_high_water is not None:
            return clock.epoch_high_water
        row = conn.execute(
            "SELECT MAX(epoch) AS e FROM segment_files WHERE volume_id = ?", (volume_id,)
        ).fetchone()
        epoch = int(row["e"]) if row and row["e"] is not None else None
        if epoch is not None:
            self.clock.observe(volume_id, epoch, conn)
        return epoch

    def _settle_formal(
        self,
        volume_id: int,
        source_name: str,
        byte_size: int,
        acc: _PageAccumulator,
        high_water: int | None,
        conn: sqlite3.Connection,
    ) -> int | None:
        if acc.formal == 0:
            # 全回绕 / 全坏页：正式卷零增，不写段文件，不抬用量。
            return None
        max_seg = self.segments.max_seg_no(volume_id, conn)
        seg_no = max_seg + 1  # 单调段号窗：回绕段永远不会把段号推到"崭新"值
        self.segments.insert_segment(
            volume_id,
            seg_no=seg_no,
            epoch=acc.max_epoch,
            path_label=source_name,
            byte_size=byte_size,
            page_count=acc.formal,
            formal_status="formal",
            conn=conn,
        )
        self.volumes.bump_used_pages(volume_id, acc.formal, conn)
        if high_water is None or acc.max_epoch > high_water:
            self.clock.observe(volume_id, acc.max_epoch, conn)
        self.clock.observe_seg_no(volume_id, seg_no, conn)
        return seg_no

    def _settle_job(
        self,
        volume_id: int,
        job_id: int,
        job_key: str,
        source_name: str,
        byte_size: int,
        acc: _PageAccumulator,
        formal_seg_no: int | None,
        policy: str,
        conn: sqlite3.Connection,
    ) -> None:
        reject_like = acc.bad + acc.rewound + acc.dropped
        state = "done" if reject_like == 0 else "done_with_rejects"
        self.jobs.finish_job(job_id, state, acc.good, acc.bad + acc.rewound + acc.dropped, conn)
        seg_no = formal_seg_no if formal_seg_no is not None else self.segments.max_seg_no(volume_id, conn)
        detail = (
            f"{source_name}:good {acc.good} formal {acc.formal} "
            f"bad {acc.bad} rewind {acc.rewound} drop {acc.dropped} policy {policy}"
        )
        self.journal.append(
            volume_id, seg_no, acc.max_lsn, "ingest", detail, conn
        )
        if acc.rewound:
            self.journal.append(
                volume_id, seg_no, acc.max_lsn, "clock_rewind_hold",
                f"{source_name}: {acc.rewound} 页倒拨回绕，正式卷零增，入隔离廊争议版本", conn,
            )
        if acc.dropped:
            self.journal.append(
                volume_id, seg_no, acc.max_lsn, "clock_rewind_drop",
                f"{source_name}: {acc.dropped} 页倒拨回绕，无状态丢弃", conn,
            )
        if not acc.formal and (acc.rewound or acc.dropped):
            self.journal.append(
                volume_id, seg_no, acc.max_lsn, "formal_zero_grow",
                f"{source_name}: 本次投喂正式段卷零增（job {job_key}）", conn,
            )

    # -------------------------------------------------------------- promotion
    def promote_quarantine(self, quarantine_id: int, operator_id: int, retry_epoch: int) -> PromotionOutcome:
        """值班核实新纪元后：把争议段页派生成新时间戳版本，重过全量解码，单独落正式卷。

        规则：
          - 只能提升 ``pending`` 争议行；
          - ``retry_epoch`` 必须严格大于该卷当前时间戳高水位（真正的新纪元）；
          - 先派生新页头并完整重解码，全部通过才落库；
          - 以**新段号**插入，既有段页零覆写；隔离行标记 promoted。
        """
        job_key = f"prm-{secrets.token_hex(6)}"
        with self.store.transaction() as conn:
            qrow = self.quarantine.by_id(quarantine_id, conn)
            if qrow is None:
                raise IngestError("隔离行不存在")
            if qrow["dispute_state"] != "pending":
                raise IngestError("该隔离行已处置，不可重复提升")
            volume_id = int(qrow["volume_id"])
            clock = self.clock.ensure(volume_id, conn)
            high_water = self._reconcile_high_water(volume_id, clock, conn)
            if high_water is not None and retry_epoch <= high_water:
                raise IngestError(
                    f"重试纪元 {retry_epoch} 未越过段卷时间戳高水位 {high_water}，不构成新纪元"
                )
            raw_page = bytes.fromhex(str(qrow["raw_hex"]))
            derived = _retag_epoch(raw_page, retry_epoch)
            job_id = self.jobs.create_job(job_key, operator_id, volume_id, f"retry:{quarantine_id}", conn)
            seg_no = self.segments.max_seg_no(volume_id, conn) + 1
            self.segments.insert_segment(
                volume_id,
                seg_no=seg_no,
                epoch=retry_epoch,
                path_label=f"promote:q{quarantine_id}",
                byte_size=len(derived),
                page_count=1,
                formal_status="formal",
                conn=conn,
            )
            self.jobs.add_page_row(job_id, 0, _lsn_of(derived), "accept", None, [], conn)
            self.jobs.finish_job(job_id, "done", 1, 0, conn)
            self.volumes.bump_used_pages(volume_id, 1, conn)
            self.clock.observe(volume_id, retry_epoch, conn)
            self.clock.observe_seg_no(volume_id, seg_no, conn)
            seg_row = conn.execute(
                "SELECT id FROM segment_files WHERE volume_id = ? AND seg_no = ?",
                (volume_id, seg_no),
            ).fetchone()
            self.quarantine.mark_promoted(quarantine_id, retry_epoch, int(seg_row["id"]), conn)
            self.journal.append(
                volume_id, seg_no, _lsn_of(derived), "promote_quarantine",
                f"隔离 {quarantine_id} 派生成 epoch {retry_epoch} 新段 {seg_no}，既有段页零覆写", conn,
            )
        return PromotionOutcome(
            quarantine_id=quarantine_id, seg_no=seg_no, epoch=retry_epoch, page_count=1, job_key=job_key
        )


def _retag_epoch(page: bytes, epoch: int) -> bytes:
    """派生新时间戳版本并重算 CRC，随后整页重解码校验；不合格即拒绝。"""
    import struct

    from walseg.wal.constants import FOOTER_CRC_OFFSET
    from walseg.wal.crc import crc32_bytes
    from walseg.wal.page_codec import PageCodecError, decode_page

    if len(page) != 512:
        raise IngestError("争议行字节不是一页 512 字节，无法派生")
    buf = bytearray(page)
    struct.pack_into("<I", buf, 6, epoch & 0xFFFFFFFF)
    struct.pack_into("<I", buf, FOOTER_CRC_OFFSET, crc32_bytes(bytes(buf[:FOOTER_CRC_OFFSET])))
    derived = bytes(buf)
    try:
        decode_page(derived, strict_crc=True)
    except PageCodecError as exc:
        raise IngestError(f"派生版本重解码失败：{exc.code}") from exc
    return derived


def _lsn_of(page: bytes) -> int:
    import struct

    return struct.unpack_from("<Q", page, 10)[0]
