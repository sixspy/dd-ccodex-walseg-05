"""应用路由注册。"""

from __future__ import annotations

from dataclasses import asdict

from fastapi import Depends, FastAPI, File, Form, UploadFile
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from walseg.api.deps import get_auth, get_store, require_operator
from walseg.ingest.pipeline import IngestError, IngestPipeline
from walseg.ingest.validators import validate_byte_length, validate_source_name
from walseg.journal.replay import ReplayPlanner, format_journal_row
from walseg.settings import SESSION_COOKIE, repo_root
from walseg.slotbook.registry import discover_faults
from walseg.store.clock_policy import ClockPolicyError, KNOWN_POLICIES, VolumeClockRepo
from walseg.store.clock_reconcile import reconcile_clock_surfaces
from walseg.store.repos import IngestRepo, QuarantineRepo, SegmentRepo, VolumeRepo
from walseg.store.volume_stats import all_volume_cards, volume_dashboard
from walseg.api.help_text import help_bundle
from walseg.wal.record_lexicon import export_flat, lexicon_stats
from walseg.wal.segment_scan import iter_page_rows, scan_to_api


def create_app() -> FastAPI:
    app = FastAPI(title="WAL 段实验室", version="0.1.0")
    static_root = repo_root() / "static"

    @app.get("/api/health")
    def health():
        return {"ok": True, "service": "walseg"}

    @app.get("/api/help")
    def help_index():
        return {"ok": True, "items": help_bundle()}

    @app.post("/api/auth/login")
    async def login(payload: dict):
        login_name = str(payload.get("login", "")).strip()
        password = str(payload.get("password", ""))
        result = get_auth().login(login_name, password)
        if result is None:
            return {"ok": False, "message": "账号或口令错误"}
        token, profile = result
        from fastapi.responses import JSONResponse

        resp = JSONResponse({"ok": True, "profile": profile})
        resp.set_cookie(SESSION_COOKIE, token, httponly=True, samesite="lax")
        return resp

    @app.get("/api/auth/me")
    def me(profile: dict = Depends(require_operator)):
        return {"ok": True, "profile": profile}

    @app.get("/api/volumes")
    def list_volumes(profile: dict = Depends(require_operator)):
        store = get_store()
        rows = VolumeRepo(store).list_volumes()
        return {"ok": True, "items": rows}

    @app.get("/api/volumes/{vol_key}/segments")
    def list_segments(vol_key: str, profile: dict = Depends(require_operator)):
        store = get_store()
        vol = VolumeRepo(store).by_key(vol_key)
        if vol is None:
            return {"ok": False, "message": "段卷不存在"}
        segs = SegmentRepo(store).list_for_volume(int(vol["id"]))
        return {"ok": True, "items": segs}

    @app.get("/api/journal/recent")
    def journal_recent(profile: dict = Depends(require_operator)):
        store = get_store()
        rows = ReplayPlanner(store).recent_feed(60)
        return {"ok": True, "items": [format_journal_row(row) for row in rows]}

    @app.get("/api/quarantine/{vol_key}")
    def quarantine_list(vol_key: str, profile: dict = Depends(require_operator)):
        store = get_store()
        vol = VolumeRepo(store).by_key(vol_key)
        if vol is None:
            return {"ok": False, "message": "段卷不存在"}
        rows = QuarantineRepo(store).list_for_volume(int(vol["id"]))
        return {"ok": True, "items": rows}

    @app.post("/api/ingest/upload")
    async def ingest_upload(
        vol_key: str = Form(...),
        source_name: str = Form(...),
        strict_crc: bool = Form(True),
        file: UploadFile = File(...),
        profile: dict = Depends(require_operator),
    ):
        store = get_store()
        vol = VolumeRepo(store).by_key(vol_key)
        if vol is None:
            return {"ok": False, "message": "段卷不存在"}
        raw = await file.read()
        ok_len, msg = validate_byte_length(raw)
        if not ok_len:
            return {"ok": False, "message": msg}
        ok_name, name_or_msg = validate_source_name(source_name)
        if not ok_name:
            return {"ok": False, "message": name_or_msg}
        try:
            outcome = IngestPipeline(store).run(
                int(profile["id"]), vol_key, name_or_msg, raw, strict_crc=strict_crc
            )
        except IngestError as exc:
            return {"ok": False, "message": str(exc)}
        return {"ok": True, "outcome": asdict(outcome)}

    @app.post("/api/ingest/promote/{quarantine_id}")
    def promote_quarantine(
        quarantine_id: int,
        payload: dict,
        profile: dict = Depends(require_operator),
    ):
        retry_epoch = payload.get("retry_epoch")
        if not isinstance(retry_epoch, int) or retry_epoch < 0:
            return {"ok": False, "message": "retry_epoch 必须为非负整数"}
        try:
            outcome = IngestPipeline(get_store()).promote_quarantine(
                quarantine_id, int(profile["id"]), retry_epoch
            )
        except IngestError as exc:
            return {"ok": False, "message": str(exc)}
        return {"ok": True, "promotion": asdict(outcome)}

    @app.get("/api/clock/{vol_key}")
    def clock_policy(vol_key: str, profile: dict = Depends(require_operator)):
        store = get_store()
        vol = VolumeRepo(store).by_key(vol_key)
        if vol is None:
            return {"ok": False, "message": "段卷不存在"}
        clock = VolumeClockRepo(store).ensure(int(vol["id"]))
        reconcile = reconcile_clock_surfaces(store, vol_key)
        return {
            "ok": True,
            "known_policies": sorted(KNOWN_POLICIES),
            "clock": {
                "policy": clock.policy,
                "locked": clock.locked,
                "epoch_high_water": clock.epoch_high_water,
                "seg_no_high_water": clock.seg_no_high_water,
            },
            "settlement": reconcile,
        }

    @app.post("/api/clock/{vol_key}/policy")
    def lock_clock_policy(vol_key: str, payload: dict, profile: dict = Depends(require_operator)):
        store = get_store()
        vol = VolumeRepo(store).by_key(vol_key)
        if vol is None:
            return {"ok": False, "message": "段卷不存在"}
        policy = str(payload.get("policy", ""))
        try:
            clock = VolumeClockRepo(store).lock_policy(int(vol["id"]), policy)
        except ClockPolicyError as exc:
            return {"ok": False, "message": str(exc)}
        return {
            "ok": True,
            "clock": {
                "policy": clock.policy,
                "locked": clock.locked,
                "epoch_high_water": clock.epoch_high_water,
                "seg_no_high_water": clock.seg_no_high_water,
            },
        }

    @app.get("/api/volumes/{vol_key}/settlement")
    def volume_settlement(vol_key: str, profile: dict = Depends(require_operator)):
        result = reconcile_clock_surfaces(get_store(), vol_key)
        return result

    @app.get("/api/ingest/jobs/{job_key}")
    def ingest_job(job_key: str, profile: dict = Depends(require_operator)):
        detail = IngestRepo(get_store()).job_detail(job_key)
        if detail is None:
            return {"ok": False, "message": "作业不存在"}
        return {"ok": True, "job": detail}

    @app.post("/api/decode/preview")
    async def decode_preview(
        vol_key: str = Form(""),
        file: UploadFile = File(...),
        profile: dict = Depends(require_operator),
    ):
        raw = await file.read()
        store = get_store()
        epoch_high_water = None
        if vol_key:
            vol = VolumeRepo(store).by_key(vol_key)
            if vol is not None:
                clock = VolumeClockRepo(store).ensure(int(vol["id"]))
                epoch_high_water = clock.epoch_high_water
                if epoch_high_water is None:
                    row = store.fetchone(
                        "SELECT MAX(epoch) AS e FROM segment_files WHERE volume_id = ?",
                        (int(vol["id"]),),
                    )
                    epoch_high_water = None if row is None or row["e"] is None else int(row["e"])
        rows = list(iter_page_rows(raw, strict_crc=True))
        return {"ok": True, "pages": scan_to_api(rows, epoch_high_water=epoch_high_water)}

    @app.get("/api/slotbook/faults")
    def slotbook_faults(profile: dict = Depends(require_operator)):
        return {"ok": True, "items": discover_faults()}

    @app.get("/api/volumes/board")
    def volumes_board(profile: dict = Depends(require_operator)):
        return {"ok": True, "items": all_volume_cards(get_store())}

    @app.get("/api/volumes/{vol_key}/board")
    def volume_board(vol_key: str, profile: dict = Depends(require_operator)):
        board = volume_dashboard(get_store(), vol_key)
        if board is None:
            return {"ok": False, "message": "段卷不存在"}
        return {"ok": True, "board": board}

    @app.get("/api/lexicon/samples")
    def lexicon_samples(profile: dict = Depends(require_operator)):
        return {"ok": True, "stats": lexicon_stats(), "items": export_flat()[:40]}

    app.mount("/assets", StaticFiles(directory=str(static_root / "assets")), name="assets")

    @app.get("/")
    def index_page():
        return FileResponse(static_root / "index.html")

    return app
