"""Plataforma de chat em tempo real distribuída (Flask + Redis + SSE)."""
import json
import logging
import os
import queue
from types import SimpleNamespace

import redis
from flask import Flask, Response, jsonify, request, send_from_directory
from werkzeug.exceptions import HTTPException

from .config import Config
from .hub import Hub, Reaper, RESYNC, OVERFLOW
from .store import Store

STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")


def _sse(event: str, event_id, data: str) -> str:
    out = ""
    if event_id is not None:
        out += f"id: {event_id}\n"
    return out + f"event: {event}\ndata: {data}\n\n"


def _json_error(status: int, message: str):
    resp = jsonify({"error": message})
    resp.status_code = status
    return resp


def _clean_str(value, max_len: int):
    if not isinstance(value, str):
        return None
    value = value.strip()
    if not value or len(value) > max_len:
        return None
    return value


def create_app(config: Config = None) -> Flask:
    cfg = config or Config()
    app = Flask(__name__, static_folder=None)
    store = Store(cfg)
    hub = Hub(cfg, store.r)
    reaper = Reaper(cfg, store)

    hub.start()
    reaper.start()

    def close():
        reaper.close()
        hub.close()

    app.chat = SimpleNamespace(cfg=cfg, store=store, hub=hub, reaper=reaper, close=close)

    # ------------------------------------------------------------------
    # infraestrutura
    # ------------------------------------------------------------------
    @app.after_request
    def add_replica_header(resp):
        resp.headers["X-Replica"] = cfg.replica_name
        return resp

    @app.errorhandler(redis.RedisError)
    def redis_down(exc):
        logging.getLogger("chat").error("Redis indisponível: %s", exc)
        return _json_error(503, "serviço temporariamente indisponível (Redis)")

    @app.errorhandler(HTTPException)
    def http_error(exc):
        return _json_error(exc.code, exc.description)

    @app.get("/")
    def index():
        return send_from_directory(STATIC_DIR, "index.html")

    @app.get("/livez")
    def livez():
        # Liveness: só diz que o processo responde. Não consulta o Redis de propósito,
        # para que uma queda do Redis não faça o Kubernetes reiniciar todas as réplicas.
        return jsonify({"status": "alive"})

    @app.get("/healthz")
    def healthz():
        # Readiness: a réplica só recebe tráfego se alcança o Redis.
        try:
            store.ping()
        except redis.RedisError:
            return _json_error(503, "redis indisponível")
        return jsonify({"status": "ready"})

    @app.get("/info")
    def info():
        return jsonify({"replica": cfg.replica_name, "history_limit": cfg.history_limit,
                        "presence_ttl": cfg.presence_ttl})

    # ------------------------------------------------------------------
    # salas
    # ------------------------------------------------------------------
    def require_room(rid):
        room = store.get_room(rid)
        if room is None:
            return None, _json_error(404, "sala não encontrada")
        return room, None

    @app.post("/rooms")
    def create_room():
        body = request.get_json(silent=True) or {}
        name = _clean_str(body.get("name"), cfg.max_room_name)
        if not name:
            return _json_error(400, f"'name' é obrigatório (1 a {cfg.max_room_name} caracteres)")
        return jsonify(store.create_room(name)), 201

    @app.get("/rooms")
    def list_rooms():
        return jsonify({"rooms": store.list_rooms()})

    # ------------------------------------------------------------------
    # mensagens
    # ------------------------------------------------------------------
    @app.post("/rooms/<rid>/messages")
    def send_message(rid):
        body = request.get_json(silent=True) or {}
        user = _clean_str(body.get("user"), cfg.max_user_name)
        text = _clean_str(body.get("text"), cfg.max_text)
        if not user:
            return _json_error(400, f"'user' é obrigatório (1 a {cfg.max_user_name} caracteres)")
        if not text:
            return _json_error(400, f"'text' é obrigatório (1 a {cfg.max_text} caracteres)")
        idem_key = request.headers.get("Idempotency-Key")
        if idem_key is not None:
            idem_key = idem_key.strip()
            if not idem_key or len(idem_key) > 200:
                return _json_error(400, "Idempotency-Key inválida (1 a 200 caracteres)")

        status, msg = store.send_message(rid, user, text, idem_key)
        if status == "no_room":
            return _json_error(404, "sala não encontrada")
        if status == "conflict":
            return _json_error(422, "Idempotency-Key já usada com um corpo diferente")
        resp = jsonify(msg)
        if status == "replay":
            resp.status_code = 200
            resp.headers["Idempotent-Replayed"] = "true"
        else:
            resp.status_code = 201
        return resp

    @app.get("/rooms/<rid>/messages")
    def get_messages(rid):
        _, err = require_room(rid)
        if err:
            return err
        try:
            after_seq = int(request.args.get("after_seq", 0))
            limit = request.args.get("limit")
            limit = int(limit) if limit is not None else None
            if after_seq < 0 or (limit is not None and limit < 1):
                raise ValueError
        except ValueError:
            return _json_error(400, "'after_seq' e 'limit' devem ser inteiros (after_seq >= 0, limit >= 1)")
        msgs = store.history(rid, after_seq, limit)
        return jsonify({
            "room": rid,
            "messages": msgs,
            "next_after_seq": msgs[-1]["seq"] if msgs else after_seq,
            "last_seq": store.last_seq(rid),
        })

    @app.delete("/rooms/<rid>/messages/<msg_id>")
    def delete_message(rid, msg_id):
        _, err = require_room(rid)
        if err:
            return err
        if not msg_id.isdigit():
            return _json_error(404, "mensagem não encontrada")
        body = request.get_json(silent=True) or {}
        user = _clean_str(request.headers.get("X-User") or request.args.get("user") or body.get("user"),
                          cfg.max_user_name)
        if not user:
            return _json_error(400, "informe o usuário (cabeçalho X-User, ?user= ou corpo JSON)")
        status, msg = store.delete_message(rid, int(msg_id), user)
        if status == "not_found":
            return _json_error(404, "mensagem não encontrada (ou já descartada do histórico)")
        if status == "forbidden":
            return _json_error(403, "apenas o autor pode excluir a própria mensagem")
        return jsonify(msg), 200

    # ------------------------------------------------------------------
    # presença
    # ------------------------------------------------------------------
    @app.post("/rooms/<rid>/heartbeat")
    def heartbeat(rid):
        body = request.get_json(silent=True) or {}
        user = _clean_str(body.get("user") or request.args.get("user"), cfg.max_user_name)
        if not user:
            return _json_error(400, f"'user' é obrigatório (1 a {cfg.max_user_name} caracteres)")
        became_online = store.heartbeat(rid, user)
        if became_online is None:
            return _json_error(404, "sala não encontrada")
        return jsonify({"ok": True, "user": user, "ttl": cfg.presence_ttl, "new": became_online})

    @app.get("/rooms/<rid>/presence")
    def get_presence(rid):
        _, err = require_room(rid)
        if err:
            return err
        users = sorted(store.presence(rid))
        return jsonify({"room": rid, "users": users, "count": len(users)})

    # ------------------------------------------------------------------
    # SSE
    # ------------------------------------------------------------------
    @app.get("/rooms/<rid>/events")
    def events(rid):
        _, err = require_room(rid)
        if err:
            return err

        # Last-Event-ID (reconexão automática do navegador) tem prioridade sobre ?after_seq=
        after = None
        raw = request.headers.get("Last-Event-ID")
        if raw is None:
            raw = request.args.get("after_seq")
        if raw not in (None, ""):
            try:
                after = max(0, int(raw))
            except ValueError:
                return _json_error(400, "after_seq / Last-Event-ID devem ser inteiros")

        def stream():
            # Assina ANTES de ler o histórico: nenhum evento cai na brecha entre replay e ao vivo.
            q = hub.subscribe(rid)
            try:
                if after is None:
                    last_id = store.last_seq(rid)
                    # 'id:' sem 'data:' só fixa o Last-Event-ID do navegador no ponto atual.
                    yield f"retry: 3000\n: connected\nid: {last_id}\n\n"
                else:
                    last_id = after
                    yield "retry: 3000\n: connected\n\n"
                    for etype, eid, rec in store.events_since(rid, after):
                        if eid > last_id:
                            last_id = eid
                        yield _sse(etype, eid, json.dumps(rec, ensure_ascii=False, separators=(",", ":")))
                snapshot = {"status": "snapshot", "users": sorted(store.presence(rid))}
                yield _sse("presence", None, json.dumps(snapshot, ensure_ascii=False))

                while True:
                    try:
                        item = q.get(timeout=cfg.sse_keepalive)
                    except queue.Empty:
                        yield ": ping\n\n"
                        continue
                    if item is RESYNC or item is OVERFLOW:
                        return  # o cliente reconecta e o replay recupera o que faltou
                    etype, eid, data = item
                    if etype in ("message", "delete"):
                        if eid <= last_id:
                            continue  # já entregue no replay
                        last_id = eid
                        yield _sse(etype, eid, data)
                    else:  # presence: sem id (não entra no replay; o estado vem do snapshot)
                        yield _sse(etype, None, data)
            except redis.RedisError as exc:
                logging.getLogger("chat").error("SSE encerrado por erro no Redis: %s", exc)
            finally:
                hub.unsubscribe(rid, q)

        return Response(stream(), mimetype="text/event-stream", headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        })

    return app
