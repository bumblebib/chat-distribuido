"""Ponte Redis Pub/Sub -> conexões SSE locais, e varredor de presença.

Cada réplica mantém UMA conexão de Pub/Sub com o Redis (padrão chat:events:*)
e distribui os eventos recebidos para as filas das conexões SSE que ela mesma atende.
Assim um evento publicado por qualquer réplica chega aos clientes de todas.
"""
import json
import logging
import queue
import threading
from collections import defaultdict

import redis

from .store import EVENT_CHANNEL_PREFIX

log = logging.getLogger("chat.hub")

# Sentinelas colocadas nas filas dos clientes SSE.
RESYNC = ("resync", None, None)    # perdemos eventos (queda do Redis): cliente deve reconectar e fazer replay
OVERFLOW = ("overflow", None, None)  # cliente lento: fila cheia


class Hub:
    def __init__(self, config, redis_client: redis.Redis):
        self.cfg = config
        self.r = redis_client
        self._subs = defaultdict(set)  # room_id -> {queue.Queue}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._ready = threading.Event()
        self._thread = None

    # ---- ciclo de vida -------------------------------------------------
    def start(self, wait: float = 5.0):
        self._thread = threading.Thread(target=self._run, name="hub-pubsub", daemon=True)
        self._thread.start()
        self._ready.wait(wait)

    def close(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=3)

    # ---- assinantes locais ----------------------------------------------
    def subscribe(self, room_id: str) -> queue.Queue:
        q = queue.Queue(maxsize=self.cfg.sse_queue_size)
        with self._lock:
            self._subs[room_id].add(q)
        return q

    def unsubscribe(self, room_id: str, q: queue.Queue):
        with self._lock:
            subs = self._subs.get(room_id)
            if subs:
                subs.discard(q)
                if not subs:
                    del self._subs[room_id]

    def _deliver(self, room_id: str, item):
        with self._lock:
            targets = list(self._subs.get(room_id, ()))
        for q in targets:
            try:
                q.put_nowait(item)
            except queue.Full:
                # Cliente lento: descarta a fila e manda sinal de fechamento.
                # Ele reconecta sozinho e o replay (Last-Event-ID) recupera o que faltou.
                try:
                    while True:
                        q.get_nowait()
                except queue.Empty:
                    pass
                q.put_nowait(OVERFLOW)

    def _resync_all(self):
        with self._lock:
            all_queues = [q for subs in self._subs.values() for q in subs]
        for q in all_queues:
            try:
                q.put_nowait(RESYNC)
            except queue.Full:
                pass

    # ---- thread de Pub/Sub ----------------------------------------------
    def _run(self):
        pattern = EVENT_CHANNEL_PREFIX + "*"
        first = True
        while not self._stop.is_set():
            ps = None
            try:
                ps = self.r.pubsub(ignore_subscribe_messages=False)
                ps.psubscribe(pattern)
                while not self._stop.is_set():
                    msg = ps.get_message(timeout=0.25)
                    if msg is None:
                        continue
                    if msg["type"] == "psubscribe":
                        if not first:
                            # Reconexão: eventos podem ter sido perdidos enquanto estávamos fora.
                            log.warning("Pub/Sub reconectado; pedindo ressincronização aos clientes SSE")
                            self._resync_all()
                        first = False
                        self._ready.set()
                    elif msg["type"] == "pmessage":
                        self._dispatch(msg["channel"], msg["data"])
            except redis.RedisError as exc:
                log.error("Pub/Sub desconectado: %s", exc)
                self._stop.wait(1.0)
            finally:
                if ps is not None:
                    try:
                        ps.close()
                    except Exception:
                        pass

    def _dispatch(self, channel: str, payload: str):
        room_id = channel[len(EVENT_CHANNEL_PREFIX):]
        try:
            ev = json.loads(payload)
            data = json.dumps(ev["data"], ensure_ascii=False, separators=(",", ":"))
            item = (ev["type"], ev.get("id"), data)
        except (ValueError, KeyError):
            log.exception("evento inválido em %s", channel)
            return
        self._deliver(room_id, item)


class Reaper:
    """Varredura periódica de presença. Todas as réplicas rodam; o script Lua garante evento único."""

    def __init__(self, config, store):
        self.cfg = config
        self.store = store
        self._stop = threading.Event()
        self._thread = None

    def start(self):
        self._thread = threading.Thread(target=self._run, name="presence-reaper", daemon=True)
        self._thread.start()

    def close(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=3)

    def _run(self):
        while not self._stop.wait(self.cfg.reaper_interval):
            try:
                self.store.reap()
            except redis.RedisError as exc:
                log.error("falha na varredura de presença: %s", exc)
            except Exception:
                log.exception("erro inesperado na varredura de presença")
