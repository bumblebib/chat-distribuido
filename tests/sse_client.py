"""Cliente SSE mínimo para os testes (socket puro + parser de text/event-stream).

Usa HTTP/1.0 de propósito: a resposta vem sem chunked, e fechar o socket encerra
a conexão na hora (sem travar em leituras bloqueadas de outra thread).
"""
import json
import socket
import threading
import time
from urllib.parse import quote, urlencode, urlparse


class SSEClient:
    def __init__(self, url, headers=None, params=None):
        u = urlparse(url)
        path = u.path + (("?" + urlencode(params)) if params else "")
        self.sock = socket.create_connection((u.hostname, u.port), timeout=10)
        lines = [f"GET {quote(path, safe='/?=&')} HTTP/1.0", f"Host: {u.hostname}:{u.port}",
                 "Accept: text/event-stream"]
        lines += [f"{k}: {v}" for k, v in (headers or {}).items()]
        self.sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
        self.sock.settimeout(None)
        self.file = self.sock.makefile("rb")

        # A réplica só envia os cabeçalhos depois de assinar o Pub/Sub: ao ler a
        # linha de status a conexão já está "viva" para receber eventos.
        status_line = self.file.readline().decode().strip()
        self.status = int(status_line.split()[1])
        self.headers = {}
        while True:
            line = self.file.readline().decode().strip()
            if not line:
                break
            k, _, v = line.partition(":")
            self.headers[k.strip().lower()] = v.strip()

        self.events = []      # (tipo, id|None, dados)
        self.comments = []
        self.last_id = None
        self._cond = threading.Condition()
        self._thread = threading.Thread(target=self._read, daemon=True)
        self._thread.start()

    def _read(self):
        etype, eid, data = "message", None, []
        try:
            for raw in self.file:
                line = raw.decode().rstrip("\r\n")
                if line == "":
                    if data:
                        payload = json.loads("\n".join(data))
                        with self._cond:
                            self.events.append((etype, eid, payload))
                            self._cond.notify_all()
                    etype, data = "message", []
                    continue
                if line.startswith(":"):
                    with self._cond:
                        self.comments.append(line)
                        self._cond.notify_all()
                    continue
                field, _, value = line.partition(":")
                value = value[1:] if value.startswith(" ") else value
                if field == "id":
                    eid = int(value)
                    self.last_id = eid
                elif field == "event":
                    etype = value
                elif field == "data":
                    data.append(value)
        except (OSError, ValueError):
            pass

    def of_type(self, etype):
        with self._cond:
            return [e for e in self.events if e[0] == etype]

    def wait_for(self, predicate, timeout=5.0):
        """Espera até predicate(events) devolver algo verdadeiro; devolve esse valor ou levanta TimeoutError."""
        deadline = time.time() + timeout
        with self._cond:
            while True:
                result = predicate(self.events)
                if result:
                    return result
                remaining = deadline - time.time()
                if remaining <= 0:
                    raise TimeoutError(f"evento não chegou; recebidos: {self.events}")
                self._cond.wait(remaining)

    def wait_count(self, etype, n, timeout=5.0):
        def pred(evs):
            found = [e for e in evs if e[0] == etype]
            return found if len(found) >= n else None
        return self.wait_for(pred, timeout)

    def wait_comment(self, timeout=5.0):
        deadline = time.time() + timeout
        with self._cond:
            while not self.comments:
                remaining = deadline - time.time()
                if remaining <= 0:
                    raise TimeoutError("sem comentário keep-alive")
                self._cond.wait(remaining)

    def close(self):
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.close()
