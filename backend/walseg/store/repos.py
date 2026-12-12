"""仓储读写。"""

from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator

from walseg.store.sqlite_store import SqliteStore


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


class _BaseRepo:
    def __init__(self, store: SqliteStore) -> None:
        self.store = store

    @contextmanager
    def _using(self, conn: sqlite3.Connection | None) -> Iterator[sqlite3.Connection]:
        with self.store.using(conn) as active:
            yield active


class OperatorRepo(_BaseRepo):
    def by_login(self, login: str):
        return self.store.fetchone("SELECT * FROM operators WHERE login = ?", (login,))

    def insert(self, login: str, display_name: str, password_hash: str, role: str = "loader") -> int:
        self.store.execute(
            "INSERT INTO operators(login, display_name, password_hash, role, created_at) VALUES (?,?,?,?,?)",
            (login, display_name, password_hash, role, utc_now()),
        )
        row = self.store.fetchone("SELECT id FROM operators WHERE login = ?", (login,))
        return int(row["id"]) if row else 0


class SessionRepo(_BaseRepo):
    def save(self, token: str, operator_id: int, expires_at: str) -> None:
        self.store.execute(
            "INSERT OR REPLACE INTO sessions(token, operator_id, expires_at) VALUES (?,?,?)",
            (token, operator_id, expires_at),
        )

    def get(self, token: str):
        return self.store.fetchone("SELECT * FROM sessions WHERE token = ?", (token,))


class VolumeRepo(_BaseRepo):
    def list_volumes(self) -> list[dict[str, Any]]:
        rows = self.store.fetchall("SELECT * FROM segment_volumes ORDER BY vol_key")
        return [dict(row) for row in rows]

    def by_key(self, vol_key: str, conn: sqlite3.Connection | None = None):
        with self._using(conn) as c:
            return c.execute(
                "SELECT * FROM segment_volumes WHERE vol_key = ?", (vol_key,)
            ).fetchone()

    def bump_used_pages(self, volume_id: int, delta: int, conn: sqlite3.Connection | None = None) -> None:
        if delta == 0:
            return
        with self._using(conn) as c:
            c.execute(
                "UPDATE segment_volumes SET used_pages = used_pages + ? WHERE id = ?",
                (delta, volume_id),
            )


class SegmentRepo(_BaseRepo):
    def list_for_volume(
        self, volume_id: int, conn: sqlite3.Connection | None = None
    ) -> list[dict[str, Any]]:
        with self._using(conn) as c:
            rows = c.execute(
                "SELECT * FROM segment_files WHERE volume_id = ? ORDER BY seg_no",
                (volume_id,),
            ).fetchall()
            return [dict(row) for row in rows]

    def max_seg_no(self, volume_id: int, conn: sqlite3.Connection | None = None) -> int:
        with self._using(conn) as c:
            row = c.execute(
                "SELECT COALESCE(MAX(seg_no), 0) AS m FROM segment_files WHERE volume_id = ?",
                (volume_id,),
            ).fetchone()
            return int(row["m"])

    def insert_segment(
        self,
        volume_id: int,
        seg_no: int,
        epoch: int,
        path_label: str,
        byte_size: int,
        page_count: int,
        formal_status: str,
        conn: sqlite3.Connection | None = None,
    ) -> int:
        """只插入新段号；既有段号一律视为冲突，绝不覆写。"""
        with self._using(conn) as c:
            cur = c.execute(
                """
                INSERT INTO segment_files(volume_id, seg_no, epoch, path_label, byte_size, page_count, formal_status)
                VALUES (?,?,?,?,?,?,?)
                """,
                (volume_id, seg_no, epoch, path_label, byte_size, page_count, formal_status),
            )
            return int(cur.lastrowid or 0)

    def by_id(self, segment_id: int, conn: sqlite3.Connection | None = None):
        with self._using(conn) as c:
            return c.execute(
                "SELECT * FROM segment_files WHERE id = ?", (segment_id,)
            ).fetchone()

    def upsert_segment(
        self,
        volume_id: int,
        seg_no: int,
        epoch: int,
        path_label: str,
        byte_size: int,
        page_count: int,
        formal_status: str,
    ) -> None:
        """保留给冷启动灌种；运行期投喂走 insert_segment。"""
        self.store.execute(
            """
            INSERT INTO segment_files(volume_id, seg_no, epoch, path_label, byte_size, page_count, formal_status)
            VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(volume_id, seg_no) DO UPDATE SET
                epoch=excluded.epoch,
                path_label=excluded.path_label,
                byte_size=excluded.byte_size,
                page_count=excluded.page_count,
                formal_status=excluded.formal_status
            """,
            (volume_id, seg_no, epoch, path_label, byte_size, page_count, formal_status),
        )


class IngestRepo(_BaseRepo):
    def create_job(
        self,
        job_key: str,
        operator_id: int,
        volume_id: int,
        source_name: str,
        conn: sqlite3.Connection | None = None,
    ) -> int:
        with self._using(conn) as c:
            c.execute(
                """
                INSERT INTO ingest_jobs(job_key, operator_id, volume_id, source_name, state, created_at)
                VALUES (?,?,?,?,'running',?)
                """,
                (job_key, operator_id, volume_id, source_name, utc_now()),
            )
            row = c.execute("SELECT id FROM ingest_jobs WHERE job_key = ?", (job_key,)).fetchone()
            return int(row["id"]) if row else 0

    def finish_job(
        self,
        job_id: int,
        state: str,
        good: int,
        bad: int,
        conn: sqlite3.Connection | None = None,
    ) -> None:
        with self._using(conn) as c:
            c.execute(
                """
                UPDATE ingest_jobs
                SET state = ?, good_pages = ?, bad_pages = ?, finished_at = ?
                WHERE id = ?
                """,
                (state, good, bad, utc_now(), job_id),
            )

    def add_page_row(
        self,
        job_id: int,
        page_index: int,
        lsn: int | None,
        verdict: str,
        error_code: str | None,
        preview: list[dict],
        conn: sqlite3.Connection | None = None,
    ) -> None:
        with self._using(conn) as c:
            c.execute(
                """
                INSERT INTO ingest_page_rows(job_id, page_index, lsn, verdict, error_code, preview_json)
                VALUES (?,?,?,?,?,?)
                """,
                (job_id, page_index, lsn, verdict, error_code, json.dumps(preview, ensure_ascii=False)),
            )

    def job_detail(self, job_key: str) -> dict[str, Any] | None:
        job = self.store.fetchone("SELECT * FROM ingest_jobs WHERE job_key = ?", (job_key,))
        if job is None:
            return None
        pages = self.store.fetchall(
            "SELECT * FROM ingest_page_rows WHERE job_id = ? ORDER BY page_index",
            (job["id"],),
        )
        payload = dict(job)
        payload["pages"] = [dict(row) for row in pages]
        return payload


class JournalRepo(_BaseRepo):
    def append(
        self,
        volume_id: int,
        seg_no: int,
        lsn: int,
        action: str,
        detail: str = "",
        conn: sqlite3.Connection | None = None,
    ) -> None:
        with self._using(conn) as c:
            c.execute(
                """
                INSERT INTO journal_entries(volume_id, seg_no, lsn, action, detail, created_at)
                VALUES (?,?,?,?,?,?)
                """,
                (volume_id, seg_no, lsn, action, detail, utc_now()),
            )

    def list_recent(self, limit: int = 50) -> list[dict[str, Any]]:
        rows = self.store.fetchall(
            "SELECT * FROM journal_entries ORDER BY id DESC LIMIT ?",
            (limit,),
        )
        return [dict(row) for row in rows]


class QuarantineRepo(_BaseRepo):
    def add(
        self,
        volume_id: int,
        page_index: int,
        error_code: str,
        raw_hex: str,
        conn: sqlite3.Connection | None = None,
        *,
        job_id: int | None = None,
        source_name: str = "",
        page_epoch: int | None = None,
        page_lsn: int | None = None,
        dispute_state: str = "pending",
    ) -> None:
        with self._using(conn) as c:
            c.execute(
                """
                INSERT INTO quarantine_rows(
                    volume_id, page_index, error_code, raw_hex, created_at,
                    job_id, source_name, page_epoch, page_lsn, dispute_state
                ) VALUES (?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(volume_id, page_index, page_epoch, error_code)
                    WHERE dispute_state = 'pending'
                DO NOTHING
                """,
                (
                    volume_id,
                    page_index,
                    error_code,
                    raw_hex,
                    utc_now(),
                    job_id,
                    source_name,
                    page_epoch,
                    page_lsn,
                    dispute_state,
                ),
            )

    def by_id(self, row_id: int, conn: sqlite3.Connection | None = None):
        with self._using(conn) as c:
            return c.execute("SELECT * FROM quarantine_rows WHERE id = ?", (row_id,)).fetchone()

    def mark_promoted(
        self,
        row_id: int,
        retry_epoch: int,
        segment_id: int,
        conn: sqlite3.Connection | None = None,
    ) -> None:
        with self._using(conn) as c:
            c.execute(
                """
                UPDATE quarantine_rows
                SET dispute_state = 'promoted', retry_epoch = ?, segment_id = ?, resolved_at = ?
                WHERE id = ? AND dispute_state = 'pending'
                """,
                (retry_epoch, segment_id, utc_now(), row_id),
            )

    def list_for_volume(
        self, volume_id: int, conn: sqlite3.Connection | None = None
    ) -> list[dict[str, Any]]:
        with self._using(conn) as c:
            rows = c.execute(
                "SELECT * FROM quarantine_rows WHERE volume_id = ? ORDER BY id DESC",
                (volume_id,),
            ).fetchall()
            return [dict(row) for row in rows]
