"""Flask 入口：网页表单 + JSON API 共用同一套存储逻辑。"""
from __future__ import annotations

import json

from flask import Flask, jsonify, render_template, request

from .storage import BatchRejected, NoiseStore
from .validation import ACTION_UPSERT, ACTION_WITHDRAW, ValidationError


def create_app() -> Flask:
    app = Flask(__name__)
    store = NoiseStore()
    store.init_db()
    app.extensions["noise_store"] = store

    def _parse_payload():
        """同时支持 application/json 与网页表单（表单里放 JSON 文本）。"""
        if request.is_json:
            return request.get_json(force=False, silent=False)
        form = request.form.get("records", "").strip()
        if not form:
            raise ValidationError("请在文本框中粘贴 JSON 记录数组")
        try:
            return json.loads(form)
        except json.JSONDecodeError as exc:
            raise ValidationError(f"JSON 解析失败：{exc}") from exc

    def _wants_json() -> bool:
        return request.is_json or request.path.startswith("/api/")

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.post("/submit")
    @app.post("/submit/upsert")  # 网页「成批报送」表单入口
    @app.post("/api/submit")
    def submit_upsert():
        return _handle_submit(ACTION_UPSERT)

    @app.post("/submit/withdraw")
    @app.post("/api/submit/withdraw")
    def submit_withdraw():
        return _handle_submit(ACTION_WITHDRAW)

    @app.post("/api/query")
    def api_query_only():
        result = _handle_query()
        if isinstance(result, tuple):
            return result
        return jsonify(result), 200

    def _handle_submit(action: str):
        rendered_payload = ""
        try:
            payload = _parse_payload()
            # 网页表单提交失败时回填原文本，方便直接修改后重试
            rendered_payload = request.form.get("records", "")
            result = store.submit_batch(action, payload)
        except (ValidationError, BatchRejected) as exc:
            status = 409 if isinstance(exc, BatchRejected) and exc.rejected else 400
            if _wants_json():
                return jsonify({"status": "rejected", "error": str(exc)}), status
            return render_template(
                "index.html",
                error=str(exc),
                active_tab=action,
                form_payload=rendered_payload,
            ), status
        if _wants_json():
            return jsonify(result), 200
        return render_template(
            "index.html",
            message=json.dumps(result, ensure_ascii=False, indent=2),
            active_tab=action,
        )

    def _handle_query():
        street = request.values.get("street", "")
        utc_date = request.values.get("utc_date", "")
        try:
            return store.query(street, utc_date)
        except ValidationError as exc:
            if _wants_json():
                return jsonify({"error": str(exc)}), 400
            return render_template(
                "index.html",
                error=str(exc),
                active_tab="query",
                query_form={"street": street, "utc_date": utc_date},
            ), 400

    @app.route("/query", methods=["GET", "POST"])
    def query():
        if request.method == "GET":
            return render_template("index.html", active_tab="query")
        result = _handle_query()
        if isinstance(result, tuple):  # 错误响应
            return result
        if _wants_json():
            return jsonify(result), 200
        return render_template("index.html", query_result=result, active_tab="query")

    @app.get("/state")
    def state():
        return render_template("state.html", state=store.state())

    @app.get("/api/state")
    def api_state():
        return jsonify(store.state())

    @app.get("/healthz")
    def healthz():
        return jsonify({"status": "ok"})

    return app
