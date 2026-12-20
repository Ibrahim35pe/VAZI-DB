"""VAZI + Flask integration — Phase C: implemented + tested with
real Flask against a live server (tests/test_integrations.py).

    VAZI_HTTP_PORT=7655 VAZI_TOKEN=vazi_… flask --app flask_app run

Same surface as the FastAPI integration: GET /health, POST /query,
GET /changes, items CRUD demo. VAZI errors map to HTTP 400 with the
stable VAZI code in the JSON body.
"""

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk" / "python"))

from flask import Flask, jsonify, request  # noqa: E402

from vazi import RestClient, insert_into, select  # noqa: E402
from vazi.client import VaziError  # noqa: E402


def create_app(rest=None) -> Flask:
    rest = rest or RestClient(
        port=int(os.environ.get("VAZI_HTTP_PORT", "7655")),
        token=os.environ.get("VAZI_TOKEN"),
    )
    app = Flask("vazi-flask")

    @app.errorhandler(VaziError)
    def handle_vazi_error(error):
        return jsonify({"error": {"code": error.code, "message": str(error)}}), 400

    @app.get("/health")
    def health():
        return jsonify(rest.health())

    @app.post("/query")
    def query():
        body = request.get_json(force=True)
        return jsonify(
            rest.query(body["sql"], body.get("params", []), revision=body.get("revision"))
        )

    @app.get("/changes")
    def changes():
        return jsonify(
            rest.changes_since(
                int(request.args.get("since", "0")), table=request.args.get("table")
            )
        )

    @app.get("/items")
    def list_items():
        sql, params = select("items").columns("id", "label", "pts").order_by("id").build()
        return jsonify(rest.query(sql, params))

    @app.post("/items")
    def create_item():
        body = request.get_json(force=True)
        sql, params = (
            insert_into("items")
            .columns("id", "label", "pts")
            .values(body["id"], body["label"], body.get("pts", 0))
            .build()
        )
        return jsonify(rest.query(sql, params)), 201

    return app


app = create_app()
