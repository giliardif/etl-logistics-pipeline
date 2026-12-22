"""Prévia da execução real: fonte sintética, uma execução por processo."""
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from copy import deepcopy
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import shutil
import tempfile
from threading import Lock
from time import monotonic, perf_counter
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from etl_pipeline import BASE_DIR, run_pipeline

log = logging.getLogger(__name__)
STAGES = ["Extração", "Bronze", "Silver", "Gold", "Publicação"]


def now():
    return datetime.now(timezone.utc).isoformat()


class RunConflict(Exception):
    def __init__(self, run):
        self.run = run


class RunCooldown(Exception):
    def __init__(self, seconds):
        self.seconds = seconds


class PipelineRunner:
    def __init__(self, root=None, cooldown=10, pipeline=run_pipeline):
        self.root = Path(root) if root else Path(tempfile.mkdtemp(prefix="logistics-preview-"))
        self.root.mkdir(parents=True, exist_ok=True)
        self.cooldown = cooldown
        self.pipeline = pipeline
        self.lock = Lock()
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="logistics-etl")
        self.runs, self.active = {}, None
        self.history, self.starts = deque(maxlen=10), deque()
        self.last_started = float("-inf")
        self.report = json.loads((BASE_DIR / "data/gold/report.json").read_text(encoding="utf-8"))
        self.closed = False

    def latest(self):
        with self.lock:
            return deepcopy(self.runs[self.history[-1]]) if self.history else None

    def get(self, run_id):
        with self.lock:
            return deepcopy(self.runs.get(run_id))

    def get_report(self):
        with self.lock:
            return deepcopy(self.report)

    def start(self):
        with self.lock:
            if self.closed:
                raise RuntimeError("Servidor encerrando")
            if self.active:
                raise RunConflict(deepcopy(self.runs[self.active]))
            tick = monotonic()
            while self.starts and self.starts[0] < tick - 3600:
                self.starts.popleft()
            remaining = self.cooldown - (tick - self.last_started)
            if remaining > 0:
                raise RunCooldown(max(1, int(remaining) + 1))
            if len(self.starts) >= 60:
                raise RunCooldown(max(1, int(3600 - (tick - self.starts[0])) + 1))
            run_id = str(uuid4())
            run = {"id": run_id, "status": "queued", "started_at": now(), "finished_at": None,
                   "duration_ms": None, "source": "synthetic", "quality": None, "error": None,
                   "stages": [{"stage": name, "status": "pending", "duration_ms": None} for name in STAGES]}
            if len(self.history) == self.history.maxlen:
                expired = self.history[0]
                self.runs.pop(expired, None)
                shutil.rmtree(self.root / expired, ignore_errors=True)
            self.runs[run_id] = run
            self.history.append(run_id)
            self.active = run_id
            self.last_started = tick
            self.starts.append(tick)
            self.executor.submit(self._execute, run_id)
            return deepcopy(run)

    def progress(self, run_id, event):
        with self.lock:
            self.runs[run_id]["status"] = "running"
            stage = next(row for row in self.runs[run_id]["stages"] if row["stage"] == event["stage"])
            stage.update(event)

    def _execute(self, run_id):
        started = perf_counter()
        try:
            result = self.pipeline(output_dir=self.root / run_id,
                                   on_progress=lambda event: self.progress(run_id, event))
            publish_tick = perf_counter()
            self.progress(run_id, {"stage": "Publicação", "status": "running"})
            result["run_id"] = run_id
            target = self.root / run_id / "gold/report.json"
            temporary = target.with_suffix(".tmp")
            temporary.write_text(json.dumps(result, ensure_ascii=False, allow_nan=False), encoding="utf-8")
            temporary.replace(target)
            with self.lock:
                self.report = result
                run = self.runs[run_id]
                run["stages"][-1].update(status="success", duration_ms=round((perf_counter()-publish_tick)*1000, 2))
                run.update(status="success", quality=result["quality"], finished_at=now(),
                           duration_ms=round((perf_counter()-started)*1000, 2))
        except Exception:
            log.exception("Execução %s falhou", run_id)
            with self.lock:
                run = self.runs[run_id]
                for row in run["stages"]:
                    if row["status"] == "running":
                        row["status"] = "failed"
                run.update(status="failed", error="Não foi possível concluir o processamento. O relatório anterior foi preservado.",
                           finished_at=now(), duration_ms=round((perf_counter()-started)*1000, 2))
        finally:
            with self.lock:
                self.active = None

    def close(self):
        with self.lock:
            self.closed = True
        self.executor.shutdown(wait=True, cancel_futures=False)
        shutil.rmtree(self.root, ignore_errors=True)


def create_app(runner=None):
    @asynccontextmanager
    async def lifespan(app):
        app.state.runner = runner or PipelineRunner()
        yield
        app.state.runner.close()

    app = FastAPI(title="Logistics — Pipeline de dados", lifespan=lifespan,
                  docs_url=None, redoc_url=None, openapi_url=None)

    @app.middleware("http")
    async def headers(request: Request, call_next):
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "same-origin"
        if request.url.path.startswith("/api/") or request.url.path == "/data/gold/report.json":
            response.headers["Cache-Control"] = "no-store"
        return response

    @app.get("/healthz")
    def healthz():
        return {"status": "ok", "environment": os.environ.get("APP_ENV", "preview")}

    @app.get("/api/pipeline")
    def pipeline_state(request: Request):
        return {"enabled": True, "environment": os.environ.get("APP_ENV", "preview"), "source": "synthetic",
                "latest_run": request.app.state.runner.latest()}

    @app.post("/api/pipeline/runs", status_code=202)
    def start_run(request: Request):
        origin = request.headers.get("origin")
        # Render fornece a URL pública por variável; não se confia em cabeçalhos de proxy arbitrários.
        expected_origin = os.environ.get("PUBLIC_ORIGIN") or os.environ.get("RENDER_EXTERNAL_URL") or str(request.base_url)
        if request.headers.get("x-pipeline-request") != "dashboard" or (
            origin and origin.rstrip("/") != expected_origin.rstrip("/")
        ):
            raise HTTPException(403, "Dispare a execução pelo painel deste projeto.")
        try:
            return request.app.state.runner.start()
        except RunConflict as error:
            return JSONResponse(status_code=409, content={"detail": "Já existe uma execução em andamento.", "run": error.run})
        except RunCooldown as error:
            return JSONResponse(status_code=429, headers={"Retry-After": str(error.seconds)},
                                content={"detail": "Aguarde antes de iniciar outra execução.", "retry_after": error.seconds})

    @app.get("/api/pipeline/runs/{run_id}")
    def get_run(run_id: str, request: Request):
        result = request.app.state.runner.get(run_id)
        if result is None:
            raise HTTPException(404, "Execução não encontrada. O serviço pode ter sido reiniciado.")
        return result

    @app.get("/data/gold/report.json")
    def get_report(request: Request):
        return request.app.state.runner.get_report()

    @app.get("/")
    @app.get("/index.html")
    def index():
        return FileResponse(BASE_DIR / "index.html")

    app.mount("/assets", StaticFiles(directory=BASE_DIR / "assets"), name="assets")
    return app


app = create_app()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")), workers=1)
