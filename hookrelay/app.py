import hashlib
import hmac
import os
from contextlib import closing

from fastapi import FastAPI, HTTPException, Request
from starlette.concurrency import run_in_threadpool

from hookrelay import config, store


def create_app(sources, db_path):
    store.init(db_path)
    app = FastAPI(title="hookrelay")

    def save(source, body, content_type, urls):
        with closing(store.connect(db_path)) as db:
            return store.add_event(db, source, body, content_type, urls)

    @app.post("/in/{source}", status_code=202)
    async def receive(source: str, request: Request):
        src = sources.get(source)
        if src is None:
            raise HTTPException(404, "unknown source")

        body = await request.body()
        sig = request.headers.get(src["signature_header"], "")
        expected = "sha256=" + hmac.new(src["secret"].encode(), body, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(sig, expected):
            raise HTTPException(401, "bad signature")

        event_id = await run_in_threadpool(
            save, source, body, request.headers.get("content-type"), src["destinations"]
        )
        return {"event_id": event_id}

    @app.get("/deliveries")
    def deliveries(status: str | None = None, limit: int = 100):
        with closing(store.connect(db_path)) as db:
            return store.list_deliveries(db, status, min(limit, 500))

    @app.post("/deliveries/{delivery_id}/retry")
    def retry(delivery_id: int):
        with closing(store.connect(db_path)) as db:
            if not store.requeue(db, delivery_id):
                raise HTTPException(404, "no failed delivery with that id")
        return {"ok": True}

    return app


def from_env():
    sources = config.load(os.environ.get("HOOKRELAY_CONFIG", "relay.toml"))
    return create_app(sources, os.environ.get("HOOKRELAY_DB", "hookrelay.db"))
