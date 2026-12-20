"""VAZI + FastAPI integration — Phase C: implemented + tested with
real FastAPI against a live server (tests/test_integrations.py).

    VAZI_HTTP_PORT=7655 VAZI_TOKEN=vazi_… uvicorn fastapi_app:app

Endpoints: GET /health, POST /query {sql, params, revision?},
GET /changes?since=&table=, plus a small items CRUD demo backed by
the query builder over REST. VAZI errors map to HTTP 400 with the
stable VAZI code in the body — never a bare 500 for a SQL error.
"""

import os
import sys
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk" / "python"))

from fastapi import FastAPI, HTTPException  # noqa: E402
from pydantic import BaseModel  # noqa: E402

from vazi import RestClient, insert_into, select  # noqa: E402
from vazi.client import VaziError  # noqa: E402


class Query(BaseModel):
    sql: str
    params: list = []
    revision: Optional[int] = None


class Item(BaseModel):
    id: int
    label: str
    pts: int = 0


def create_app(rest: Optional[RestClient] = None) -> FastAPI:
    rest = rest or RestClient(
        port=int(os.environ.get("VAZI_HTTP_PORT", "7655")),
        token=os.environ.get("VAZI_TOKEN"),
    )
    app = FastAPI(title="VAZI FastAPI integration")

    def guard(fn):
        try:
            return fn()
        except VaziError as error:
            raise HTTPException(
                status_code=400,
                detail={"code": error.code, "message": str(error)},
            ) from None

    @app.get("/health")
    def health():
        return guard(rest.health)

    @app.post("/query")
    def query(body: Query):
        return guard(lambda: rest.query(body.sql, body.params, revision=body.revision))

    @app.get("/changes")
    def changes(since: int = 0, table: Optional[str] = None):
        return guard(lambda: rest.changes_since(since, table=table))

    @app.get("/items")
    def list_items():
        sql, params = select("items").columns("id", "label", "pts").order_by("id").build()
        return guard(lambda: rest.query(sql, params))

    @app.post("/items", status_code=201)
    def create_item(item: Item):
        sql, params = (
            insert_into("items")
            .columns("id", "label", "pts")
            .values(item.id, item.label, item.pts)
            .build()
        )
        return guard(lambda: rest.query(sql, params))

    return app


app = create_app()
