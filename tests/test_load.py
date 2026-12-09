"""Comportamento sob carga: envios paralelos, duas réplicas, mesmo Redis.

Verifica que as sequências armazenadas não têm lacunas nem duplicatas (respeitando
o limite do histórico) e que o número de respostas 201 bate com o que foi armazenado.
"""
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import requests

from conftest import history, new_room

_local = threading.local()


def _session():
    if not hasattr(_local, "s"):
        _local.s = requests.Session()
    return _local.s


def _blast(replicas, room, total, workers=32, repeat_with_key=False):
    """Dispara `total` envios em paralelo, alternando entre as réplicas."""
    def go(i):
        base = replicas[i % len(replicas)].url
        headers = {"Idempotency-Key": f"carga-{i}"} if repeat_with_key else {}
        return _session().post(f"{base}/rooms/{room}/messages",
                               json={"user": f"u{i % 7}", "text": f"msg-{i}"}, headers=headers, timeout=20)

    with ThreadPoolExecutor(workers) as pool:
        return list(pool.map(go, range(total)))


def test_parallel_sends_have_no_gaps_or_duplicates(make_replicas):
    reps = make_replicas(2, history_limit=1000)
    room = new_room(reps[0].url)
    total = 400

    results = _blast(reps, room, total)

    created = [r for r in results if r.status_code == 201]
    assert len(created) == total, Counter(r.status_code for r in results)

    stored = history(reps[1].url, room, limit=1000)
    seqs = [m["seq"] for m in stored]
    assert seqs == list(range(1, total + 1))                  # sem lacunas, sem duplicatas, em ordem
    assert len(created) == len(stored)                        # 201 == armazenadas
    assert {m["text"] for m in stored} == {f"msg-{i}" for i in range(total)}  # nenhuma perdida/duplicada
    # a sequência devolvida a cada cliente é única
    assert len({r.json()["seq"] for r in created}) == total


def test_parallel_sends_respect_history_limit(make_replicas):
    limit, total = 50, 300
    reps = make_replicas(2, history_limit=limit)
    room = new_room(reps[0].url)

    results = _blast(reps, room, total)

    created = [r for r in results if r.status_code == 201]
    assert len(created) == total
    seqs = [m["seq"] for m in history(reps[0].url, room, limit=1000)]
    assert len(seqs) == min(len(created), limit)              # só cabem `limit` mensagens
    assert seqs == list(range(total - limit + 1, total + 1))  # as mais recentes, contíguas
    assert requests.get(f"{reps[1].url}/rooms/{room}/messages").json()["last_seq"] == total


def test_parallel_sends_with_retries_do_not_duplicate(make_replicas):
    """Cada envio é feito duas vezes ao mesmo tempo (retentativa) com a mesma chave."""
    reps = make_replicas(2, history_limit=1000)
    room = new_room(reps[0].url)
    total = 150

    def go(args):
        i, attempt = args
        base = reps[(i + attempt) % 2].url
        return _session().post(f"{base}/rooms/{room}/messages", json={"user": "ana", "text": f"m{i}"},
                               headers={"Idempotency-Key": f"k{i}"}, timeout=20)

    with ThreadPoolExecutor(32) as pool:
        results = list(pool.map(go, [(i, a) for i in range(total) for a in (0, 1)]))

    codes = Counter(r.status_code for r in results)
    assert codes[201] == total and codes[200] == total, codes
    stored = history(reps[0].url, room, limit=1000)
    assert [m["seq"] for m in stored] == list(range(1, total + 1))
    assert len(stored) == codes[201]
