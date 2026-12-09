"""Idempotência: repetir a mesma Idempotency-Key não duplica a mensagem."""
import time
from concurrent.futures import ThreadPoolExecutor

from conftest import history, new_room, send


def test_same_key_returns_same_message_without_duplicate(client):
    room = new_room(client.url)
    first = send(client.url, room, "ana", "oi", key="k1")
    again = send(client.url, room, "ana", "oi", key="k1")
    assert first.status_code == 201
    assert again.status_code == 200 and again.headers["Idempotent-Replayed"] == "true"
    assert again.json() == first.json()
    assert len(history(client.url, room)) == 1


def test_same_key_with_different_body_is_422(client):
    room = new_room(client.url)
    assert send(client.url, room, "ana", "oi", key="k1").status_code == 201
    assert send(client.url, room, "ana", "outro texto", key="k1").status_code == 422
    assert send(client.url, room, "bia", "oi", key="k1").status_code == 422
    assert len(history(client.url, room)) == 1


def test_no_key_means_no_deduplication(client):
    room = new_room(client.url)
    assert send(client.url, room, "ana", "oi").status_code == 201
    assert send(client.url, room, "ana", "oi").status_code == 201
    assert len(history(client.url, room)) == 2


def test_keys_are_scoped_per_room(client):
    r1, r2 = new_room(client.url, "a"), new_room(client.url, "b")
    assert send(client.url, r1, "ana", "oi", key="k").status_code == 201
    assert send(client.url, r2, "ana", "oi", key="k").status_code == 201


def test_different_keys_create_different_messages(client):
    room = new_room(client.url)
    a = send(client.url, room, "ana", "oi", key="k1").json()
    b = send(client.url, room, "ana", "oi", key="k2").json()
    assert a["seq"] != b["seq"]


def test_concurrent_requests_with_same_key_create_exactly_one_message(replicas):
    room = new_room(replicas[0].url)

    def go(i):
        return send(replicas[i % 2].url, room, "ana", "concorrente", key="mesma-chave")

    with ThreadPoolExecutor(20) as pool:
        results = list(pool.map(go, range(40)))

    codes = [r.status_code for r in results]
    assert codes.count(201) == 1 and codes.count(200) == 39
    assert len({r.json()["seq"] for r in results}) == 1
    assert len(history(replicas[0].url, room)) == 1


def test_key_expires_after_ttl(make_replicas):
    rep = make_replicas(1, idempotency_ttl=1)[0]
    room = new_room(rep.url)
    assert send(rep.url, room, "ana", "oi", key="k").status_code == 201
    assert send(rep.url, room, "ana", "oi", key="k").status_code == 200
    time.sleep(1.3)
    assert send(rep.url, room, "ana", "oi", key="k").status_code == 201   # chave expirou
