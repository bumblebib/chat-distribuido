"""Tempo real (SSE) entre réplicas, replay, exclusão e presença."""
import threading
import time

import requests

from conftest import heartbeat, new_room, send
from sse_client import SSEClient


def _ids(events, etype):
    return [e[1] for e in events if e[0] == etype]


def test_message_sent_to_one_replica_reaches_clients_of_the_other(replicas):
    a, b = replicas
    room = new_room(a.url)
    ca = SSEClient(f"{a.url}/rooms/{room}/events")
    cb = SSEClient(f"{b.url}/rooms/{room}/events")
    try:
        assert ca.headers["content-type"].startswith("text/event-stream")
        send(a.url, room, "ana", "da réplica 1")
        send(b.url, room, "bia", "da réplica 2")
        for client in (ca, cb):
            msgs = client.wait_count("message", 2)
            assert [m[1] for m in msgs] == [1, 2]                       # id: = sequência
            assert [m[2]["text"] for m in msgs] == ["da réplica 1", "da réplica 2"]
            assert [m[2]["user"] for m in msgs] == ["ana", "bia"]
    finally:
        ca.close(); cb.close()


def test_delete_is_propagated_to_all_replicas(replicas):
    a, b = replicas
    room = new_room(a.url)
    send(a.url, room, "ana", "vai sumir")
    ca = SSEClient(f"{a.url}/rooms/{room}/events")
    cb = SSEClient(f"{b.url}/rooms/{room}/events")
    try:
        assert requests.delete(f"{b.url}/rooms/{room}/messages/1", headers={"X-User": "ana"}).status_code == 200
        for client in (ca, cb):
            ev = client.wait_count("delete", 1)[0]
            assert ev[2]["seq"] == 1 and ev[2]["deleted"] is True and ev[2]["text"] == ""
            assert ev[1] == 2    # a exclusão tem o próprio id na sequência da sala
    finally:
        ca.close(); cb.close()


def test_first_connection_without_after_seq_is_live_only(client):
    room = new_room(client.url)
    send(client.url, room, "ana", "antiga")
    c = SSEClient(f"{client.url}/rooms/{room}/events")
    try:
        time.sleep(0.4)
        assert c.of_type("message") == []                  # sem replay
        send(client.url, room, "ana", "nova")
        assert c.wait_count("message", 1)[0][2]["text"] == "nova"
    finally:
        c.close()


def test_first_connection_with_after_seq_replays_missed_events(client):
    room = new_room(client.url)
    for i in range(5):
        send(client.url, room, "ana", f"m{i + 1}")
    c = SSEClient(f"{client.url}/rooms/{room}/events", params={"after_seq": 3})
    try:
        assert _ids(c.wait_count("message", 2), "message") == [4, 5]
        time.sleep(0.3)
        assert _ids(c.events, "message") == [4, 5]
    finally:
        c.close()


def test_reconnect_with_last_event_id_replays_messages_and_deletions(replicas):
    a, b = replicas
    room = new_room(a.url)
    for i in range(3):
        send(a.url, room, "ana", f"m{i + 1}")

    c1 = SSEClient(f"{a.url}/rooms/{room}/events", params={"after_seq": 0})
    c1.wait_count("message", 3)
    last = c1.last_id
    assert last == 3
    c1.close()                                             # cliente cai

    # Enquanto estava fora: exclusão de uma mensagem antiga + mensagem nova.
    requests.delete(f"{a.url}/rooms/{room}/messages/1", headers={"X-User": "ana"})   # evento id 4
    send(a.url, room, "bia", "m4")                                                    # id 5

    # Reconexão automática do navegador: Last-Event-ID, desta vez em OUTRA réplica.
    c2 = SSEClient(f"{b.url}/rooms/{room}/events", headers={"Last-Event-ID": str(last)})
    try:
        c2.wait_for(lambda evs: len([e for e in evs if e[0] in ("message", "delete")]) >= 2 or None)
        got = [(e[0], e[1]) for e in c2.events if e[0] in ("message", "delete")]
        assert got == [("delete", 4), ("message", 5)]      # só o que faltava, em ordem, sem repetir o antigo
    finally:
        c2.close()

    c3 = SSEClient(f"{b.url}/rooms/{room}/events", headers={"Last-Event-ID": "5"})
    try:
        time.sleep(0.4)
        assert [e for e in c3.events if e[0] in ("message", "delete")] == []   # nada novo
    finally:
        c3.close()


def test_replay_and_live_do_not_duplicate_or_skip(replicas):
    """Conecta com replay enquanto outro cliente envia sem parar: nada some, nada repete."""
    a, b = replicas
    room = new_room(a.url)
    total = 60

    def sender():
        for i in range(total):
            send(a.url, room, "ana", f"m{i}")

    t = threading.Thread(target=sender)
    t.start()
    time.sleep(0.05)
    c = SSEClient(f"{b.url}/rooms/{room}/events", params={"after_seq": 0})
    try:
        t.join()
        c.wait_count("message", total, timeout=10)
        time.sleep(0.3)
        ids = _ids(c.events, "message")
        assert ids == list(range(1, total + 1))
    finally:
        c.close()


def test_snapshot_and_online_event_per_replica(replicas):
    a, b = replicas
    room = new_room(a.url)
    heartbeat(a.url, room, "ana")
    cb = SSEClient(f"{b.url}/rooms/{room}/events")
    try:
        snap = cb.wait_count("presence", 1)[0][2]
        assert snap["status"] == "snapshot" and snap["users"] == ["ana"]
        heartbeat(a.url, room, "bia")
        ev = cb.wait_for(lambda evs: next((e for e in evs if e[0] == "presence" and e[2].get("user") == "bia"), None))
        assert ev[2]["status"] == "online" and ev[2]["users"] == ["ana", "bia"]
        heartbeat(a.url, room, "bia")                      # novo heartbeat não repete "online"
        time.sleep(0.3)
        assert len([e for e in cb.of_type("presence") if e[2].get("user") == "bia"]) == 1
    finally:
        cb.close()


def test_offline_event_is_emitted_exactly_once_with_two_replicas(make_replicas):
    # Duas réplicas varrendo ao mesmo tempo (a cada 0,2 s) com TTL de 1,5 s.
    a, b = make_replicas(2, presence_ttl=1.5, reaper_interval=0.2)
    room = new_room(a.url)
    ca = SSEClient(f"{a.url}/rooms/{room}/events")
    cb = SSEClient(f"{b.url}/rooms/{room}/events")
    stop = threading.Event()

    def keep_ana_alive():
        while not stop.is_set():
            heartbeat(b.url, room, "ana")
            time.sleep(0.4)

    try:
        heartbeat(a.url, room, "bia")
        t = threading.Thread(target=keep_ana_alive)
        t.start()

        for c in (ca, cb):
            ev = c.wait_for(lambda evs: next((e for e in evs if e[0] == "presence"
                                              and e[2].get("user") == "bia" and e[2]["status"] == "offline"), None),
                            timeout=6)
            assert ev[2]["users"] == ["ana"]
        time.sleep(1.0)    # tempo para uma eventual notificação duplicada aparecer

        for c in (ca, cb):
            offline = [e[2]["user"] for e in c.of_type("presence") if e[2].get("status") == "offline"]
            assert offline == ["bia"], offline             # uma única vez, e só bia
        assert requests.get(f"{a.url}/rooms/{room}/presence").json()["users"] == ["ana"]

        stop.set(); t.join()
        for c in (ca, cb):
            ev = c.wait_for(lambda evs: next((e for e in evs if e[0] == "presence"
                                              and e[2].get("user") == "ana" and e[2]["status"] == "offline"), None),
                            timeout=6)
            assert ev[2]["users"] == []                    # lista vazia chega como [] (e não como {})
    finally:
        stop.set()
        ca.close(); cb.close()


def test_keepalive_comments_are_sent(make_replicas):
    rep = make_replicas(1, sse_keepalive=0.2)[0]
    room = new_room(rep.url)
    c = SSEClient(f"{rep.url}/rooms/{room}/events")
    try:
        c.wait_comment()
        assert any(x == ": ping" for x in _wait_comments(c, 1.0))
    finally:
        c.close()


def _wait_comments(c, secs):
    time.sleep(secs)
    return list(c.comments)
