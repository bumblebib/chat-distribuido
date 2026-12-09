"""Fixtures: um redis-server real descartável e réplicas Flask reais (HTTP de verdade).

Cada "réplica" é uma instância independente da aplicação, em sua própria porta,
com seu próprio Hub de Pub/Sub e varredor de presença — todas no MESMO Redis.
É exatamente o cenário do Kubernetes, só que sem Pods.
"""
import os
import shutil
import socket
import subprocess
import sys
import threading
import time

import pytest
import redis
import requests
from werkzeug.serving import make_server

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import create_app  # noqa: E402
from app.config import Config  # noqa: E402


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def redis_url():
    if not shutil.which("redis-server"):
        pytest.skip("redis-server não encontrado no PATH")
    port = _free_port()
    proc = subprocess.Popen(
        ["redis-server", "--port", str(port), "--save", "", "--appendonly", "no", "--bind", "127.0.0.1"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    url = f"redis://127.0.0.1:{port}/0"
    client = redis.Redis.from_url(url)
    for _ in range(50):
        try:
            client.ping()
            break
        except redis.ConnectionError:
            time.sleep(0.1)
    else:
        proc.kill()
        pytest.fail("redis-server não subiu")
    yield url
    proc.terminate()
    proc.wait(timeout=5)


@pytest.fixture(autouse=True)
def clean_redis(redis_url):
    redis.Redis.from_url(redis_url).flushall()


class Replica:
    def __init__(self, redis_url, name, **overrides):
        defaults = dict(reaper_interval=0.3, sse_keepalive=15)
        defaults.update(overrides)
        self.cfg = Config(redis_url=redis_url, replica_name=name, **defaults)
        self.app = create_app(self.cfg)
        self.port = _free_port()
        self.server = make_server("127.0.0.1", self.port, self.app, threaded=True)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.port}"

    def close(self):
        self.server.shutdown()
        self.app.chat.close()


@pytest.fixture
def make_replicas(redis_url):
    created = []

    def factory(n=2, **overrides):
        reps = [Replica(redis_url, f"replica-{i + 1}", **overrides) for i in range(n)]
        created.extend(reps)
        return reps

    yield factory
    for r in created:
        r.close()


@pytest.fixture
def replicas(make_replicas):
    return make_replicas(2)


@pytest.fixture
def client(make_replicas):
    return make_replicas(1)[0]


# ---- helpers HTTP usados pelos testes ------------------------------------
def new_room(base, name="sala"):
    r = requests.post(f"{base}/rooms", json={"name": name}, timeout=5)
    assert r.status_code == 201, r.text
    return r.json()["id"]


def send(base, room, user, text, key=None):
    headers = {"Idempotency-Key": key} if key else {}
    return requests.post(f"{base}/rooms/{room}/messages", json={"user": user, "text": text},
                         headers=headers, timeout=10)


def history(base, room, **params):
    r = requests.get(f"{base}/rooms/{room}/messages", params=params, timeout=5)
    assert r.status_code == 200, r.text
    return r.json()["messages"]


def heartbeat(base, room, user):
    return requests.post(f"{base}/rooms/{room}/heartbeat", json={"user": user}, timeout=5)
