"""Testes da API REST (uma réplica)."""
import requests

from conftest import heartbeat, history, new_room, send


def test_create_and_list_rooms(client):
    r = requests.post(f"{client.url}/rooms", json={"name": "  Geral  "})
    assert r.status_code == 201
    room = r.json()
    assert room["name"] == "Geral"
    assert len(room["id"]) == 8 and isinstance(room["created_at"], int)

    other = new_room(client.url, "Outra")
    rooms = requests.get(f"{client.url}/rooms").json()["rooms"]
    assert [x["id"] for x in rooms] == [room["id"], other]


def test_create_room_validation(client):
    for body in ({}, {"name": ""}, {"name": "   "}, {"name": 5}, {"name": "x" * 61}):
        assert requests.post(f"{client.url}/rooms", json=body).status_code == 400
    assert requests.post(f"{client.url}/rooms", data="não é json").status_code == 400


def test_messages_get_increasing_sequence(client):
    room = new_room(client.url)
    for i in range(1, 4):
        r = send(client.url, room, "ana", f"msg {i}")
        assert r.status_code == 201
        m = r.json()
        assert m["seq"] == i and m["id"] == str(i)
        assert m["user"] == "ana" and m["text"] == f"msg {i}" and m["deleted"] is False
    assert [m["seq"] for m in history(client.url, room)] == [1, 2, 3]


def test_history_after_seq_and_limit(client):
    room = new_room(client.url)
    for i in range(10):
        send(client.url, room, "ana", str(i))
    assert [m["seq"] for m in history(client.url, room, after_seq=7)] == [8, 9, 10]
    assert history(client.url, room, after_seq=10) == []
    page = requests.get(f"{client.url}/rooms/{room}/messages", params={"after_seq": 2, "limit": 3}).json()
    assert [m["seq"] for m in page["messages"]] == [3, 4, 5]
    assert page["next_after_seq"] == 5 and page["last_seq"] == 10


def test_history_has_fixed_size(make_replicas):
    rep = make_replicas(1, history_limit=5)[0]
    room = new_room(rep.url)
    for i in range(1, 9):
        send(rep.url, room, "ana", str(i))
    assert [m["seq"] for m in history(rep.url, room)] == [4, 5, 6, 7, 8]  # as mais antigas saíram


def test_send_validation(client):
    room = new_room(client.url)
    bad = [{}, {"user": "ana"}, {"text": "oi"}, {"user": "", "text": "oi"}, {"user": "ana", "text": "  "},
           {"user": "a" * 33, "text": "oi"}, {"user": "ana", "text": "x" * 2001}, {"user": 1, "text": "oi"}]
    for body in bad:
        r = requests.post(f"{client.url}/rooms/{room}/messages", json=body)
        assert r.status_code == 400, body
    assert history(client.url, room) == []


def test_unknown_room_is_404_everywhere(client):
    base = f"{client.url}/rooms/naoexiste"
    assert send(client.url, "naoexiste", "ana", "oi").status_code == 404
    assert requests.get(f"{base}/messages").status_code == 404
    assert requests.get(f"{base}/presence").status_code == 404
    assert requests.get(f"{base}/events").status_code == 404
    assert requests.delete(f"{base}/messages/1", headers={"X-User": "ana"}).status_code == 404
    assert heartbeat(client.url, "naoexiste", "ana").status_code == 404


def test_bad_query_params(client):
    room = new_room(client.url)
    for params in ({"after_seq": "abc"}, {"after_seq": -1}, {"limit": 0}, {"limit": "x"}):
        assert requests.get(f"{client.url}/rooms/{room}/messages", params=params).status_code == 400


def test_delete_is_a_tombstone_that_keeps_its_position(client):
    room = new_room(client.url)
    for i in range(3):
        send(client.url, room, "ana", f"msg {i + 1}")
    r = requests.delete(f"{client.url}/rooms/{room}/messages/2", headers={"X-User": "ana"})
    assert r.status_code == 200
    assert r.json()["deleted"] is True and r.json()["text"] == ""

    msgs = history(client.url, room)
    assert [m["seq"] for m in msgs] == [1, 2, 3]                    # mantém a posição
    assert [m["deleted"] for m in msgs] == [False, True, False]
    assert msgs[1]["text"] == ""                                    # conteúdo removido

    # Apagar de novo é idempotente e não cria novo evento de exclusão.
    again = requests.delete(f"{client.url}/rooms/{room}/messages/2", headers={"X-User": "ana"})
    assert again.status_code == 200 and again.json()["deleted_seq"] == r.json()["deleted_seq"]


def test_only_the_author_can_delete(client):
    room = new_room(client.url)
    send(client.url, room, "ana", "minha")
    r = requests.delete(f"{client.url}/rooms/{room}/messages/1", headers={"X-User": "bia"})
    assert r.status_code == 403
    assert history(client.url, room)[0]["deleted"] is False
    assert requests.delete(f"{client.url}/rooms/{room}/messages/1").status_code == 400   # sem identidade
    assert requests.delete(f"{client.url}/rooms/{room}/messages/99", headers={"X-User": "ana"}).status_code == 404
    assert requests.delete(f"{client.url}/rooms/{room}/messages/abc", headers={"X-User": "ana"}).status_code == 404


def test_heartbeat_and_presence(client):
    room = new_room(client.url)
    assert requests.get(f"{client.url}/rooms/{room}/presence").json()["users"] == []
    assert heartbeat(client.url, room, "ana").json()["new"] is True
    assert heartbeat(client.url, room, "ana").json()["new"] is False
    heartbeat(client.url, room, "bia")
    data = requests.get(f"{client.url}/rooms/{room}/presence").json()
    assert data["users"] == ["ana", "bia"] and data["count"] == 2
    assert requests.post(f"{client.url}/rooms/{room}/heartbeat", json={}).status_code == 400


def test_presence_expires_without_heartbeat(make_replicas):
    rep = make_replicas(1, presence_ttl=1.0)[0]
    room = new_room(rep.url)
    heartbeat(rep.url, room, "ana")
    assert requests.get(f"{rep.url}/rooms/{room}/presence").json()["users"] == ["ana"]
    import time
    time.sleep(1.5)
    assert requests.get(f"{rep.url}/rooms/{room}/presence").json()["users"] == []


def test_infra_endpoints(replicas):
    a, b = replicas
    assert requests.get(f"{a.url}/livez").json()["status"] == "alive"
    assert requests.get(f"{a.url}/healthz").json()["status"] == "ready"
    assert requests.get(f"{a.url}/info").json()["replica"] == "replica-1"
    assert requests.get(f"{b.url}/info").headers["X-Replica"] == "replica-2"
    page = requests.get(f"{a.url}/")
    assert page.status_code == 200 and "EventSource" in page.text


def test_state_is_shared_between_replicas(replicas):
    a, b = replicas
    room = new_room(a.url)
    assert send(b.url, room, "ana", "pela réplica 2").status_code == 201
    assert send(a.url, room, "bia", "pela réplica 1").status_code == 201
    for rep in (a, b):
        assert [m["seq"] for m in history(rep.url, room)] == [1, 2]
        assert [r["id"] for r in requests.get(f"{rep.url}/rooms").json()["rooms"]] == [room]
