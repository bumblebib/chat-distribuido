"""Camada de acesso ao Redis.

Estruturas usadas (todas compartilhadas entre as réplicas):

  rooms:index              ZSET  score=criação(ms)  member=id da sala
  room:{id}                HASH  metadados (id, name, created_at)
  room:{id}:seq            STRING contador de sequência da sala (INCR)
  room:{id}:history        ZSET  score=seq  member=JSON da mensagem (tamanho fixo)
  room:{id}:presence       ZSET  score=timestamp do último heartbeat  member=usuário
  presence:rooms           SET   salas que possuem ao menos um usuário em presença
  idem:{id}:{chave}        HASH  {fp, msg}  chave de idempotência (com TTL)
  chat:events:{id}         canal Pub/Sub da sala

Atomicidade: atribuir a sequência, gravar no histórico, aparar o histórico,
registrar a chave de idempotência e publicar o evento acontecem dentro de UM
script Lua (EVAL). O Redis executa scripts sem intercalar outros comandos,
então ou tudo acontece, ou nada. (Alternativa MULTI/EXEC não serviria bem aqui:
o número de sequência precisa ser lido antes de montar a mensagem.)
O relógio usado é o do Redis (TIME), evitando divergência entre réplicas.
"""
import hashlib
import json
import secrets
from typing import Optional

import redis

EVENT_CHANNEL_PREFIX = "chat:events:"

_LUA_NOW = """
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
"""

_CREATE_ROOM = """
-- KEYS[1]=room hash  KEYS[2]=rooms:index   ARGV[1]=id ARGV[2]=name
if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
""" + _LUA_NOW + """
redis.call('HSET', KEYS[1], 'id', ARGV[1], 'name', ARGV[2], 'created_at', now)
redis.call('ZADD', KEYS[2], now, ARGV[1])
return 1
"""

_SEND = """
-- KEYS[1]=room hash  KEYS[2]=seq  KEYS[3]=history  KEYS[4]=idem key  KEYS[5]=channel
-- ARGV[1]=user ARGV[2]=text ARGV[3]=history_limit ARGV[4]=fingerprint ('' = sem idempotência) ARGV[5]=idem ttl
-- retorno: {status, mensagem_json}   status: 0 sala inexistente, 1 criada, 2 repetição, 3 conflito
if redis.call('EXISTS', KEYS[1]) == 0 then return {0, ''} end
local use_idem = ARGV[4] ~= ''
if use_idem then
  local st = redis.call('HMGET', KEYS[4], 'fp', 'msg')
  if st[1] then
    if st[1] == ARGV[4] then return {2, st[2]} end
    return {3, ''}
  end
end
""" + _LUA_NOW + """
local seq = redis.call('INCR', KEYS[2])
local rec = cjson.encode({seq = seq, id = tostring(seq), user = ARGV[1], text = ARGV[2], ts = now, deleted = false})
redis.call('ZADD', KEYS[3], seq, rec)
redis.call('ZREMRANGEBYRANK', KEYS[3], 0, -(tonumber(ARGV[3]) + 1))
if use_idem then
  redis.call('HSET', KEYS[4], 'fp', ARGV[4], 'msg', rec)
  redis.call('EXPIRE', KEYS[4], tonumber(ARGV[5]))
end
redis.call('PUBLISH', KEYS[5], '{"type":"message","id":' .. seq .. ',"data":' .. rec .. '}')
return {1, rec}
"""

_DELETE = """
-- KEYS[1]=history  KEYS[2]=seq  KEYS[3]=channel   ARGV[1]=msg_seq  ARGV[2]=user
-- retorno: {status, json}  status: 0 não existe, 1 apagada agora, 2 não é o autor, 3 já estava apagada
local found = redis.call('ZRANGEBYSCORE', KEYS[1], ARGV[1], ARGV[1])
if #found == 0 then return {0, ''} end
local rec = cjson.decode(found[1])
if rec.user ~= ARGV[2] then return {2, ''} end
if rec.deleted then return {3, found[1]} end
local dseq = redis.call('INCR', KEYS[2])
rec.deleted = true
rec.text = ''
rec.deleted_seq = dseq
local enc = cjson.encode(rec)
redis.call('ZREM', KEYS[1], found[1])
redis.call('ZADD', KEYS[1], tonumber(ARGV[1]), enc)
redis.call('PUBLISH', KEYS[3], '{"type":"delete","id":' .. dseq .. ',"data":' .. enc .. '}')
return {1, enc}
"""

_PRESENCE_EVENT = """
local function users_json(zkey, cutoff)
  local users = redis.call('ZRANGEBYSCORE', zkey, cutoff, '+inf')
  if #users == 0 then return '[]' end
  return cjson.encode(users)
end
local function presence_event(zkey, cutoff, user, status)
  return '{"type":"presence","data":{"user":' .. cjson.encode(user) ..
         ',"status":"' .. status .. '","users":' .. users_json(zkey, cutoff) .. '}}'
end
"""

_HEARTBEAT = _PRESENCE_EVENT + """
-- KEYS[1]=room hash  KEYS[2]=presence  KEYS[3]=channel  KEYS[4]=presence:rooms
-- ARGV[1]=user ARGV[2]=ttl_ms ARGV[3]=room id       retorno: {-1} sala inexistente | {novo(0/1)}
if redis.call('EXISTS', KEYS[1]) == 0 then return {-1} end
""" + _LUA_NOW + """
local added = redis.call('ZADD', KEYS[2], now, ARGV[1])
redis.call('SADD', KEYS[4], ARGV[3])
if added == 1 then
  redis.call('PUBLISH', KEYS[3], presence_event(KEYS[2], now - tonumber(ARGV[2]), ARGV[1], 'online'))
end
return {added}
"""

_REAP = _PRESENCE_EVENT + """
-- KEYS[1]=presence  KEYS[2]=channel  KEYS[3]=presence:rooms   ARGV[1]=ttl_ms ARGV[2]=room id
-- Remove usuários sem heartbeat há mais de ttl. Só quem de fato executa o ZREM publica "offline":
-- como o script é atômico, mesmo com várias réplicas varrendo ao mesmo tempo o evento sai uma única vez.
""" + _LUA_NOW + """
local cutoff = now - tonumber(ARGV[1])
local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '(' .. cutoff)
local removed = 0
for _, user in ipairs(expired) do
  if redis.call('ZREM', KEYS[1], user) == 1 then
    removed = removed + 1
    redis.call('PUBLISH', KEYS[2], presence_event(KEYS[1], cutoff, user, 'offline'))
  end
end
if redis.call('ZCARD', KEYS[1]) == 0 then redis.call('SREM', KEYS[3], ARGV[2]) end
return removed
"""


class Store:
    def __init__(self, config):
        self.cfg = config
        self.r = redis.Redis.from_url(config.redis_url, decode_responses=True)
        self._create_room = self.r.register_script(_CREATE_ROOM)
        self._send = self.r.register_script(_SEND)
        self._delete = self.r.register_script(_DELETE)
        self._heartbeat = self.r.register_script(_HEARTBEAT)
        self._reap = self.r.register_script(_REAP)

    # ---- chaves -------------------------------------------------------
    @staticmethod
    def k_room(rid): return f"room:{rid}"
    @staticmethod
    def k_seq(rid): return f"room:{rid}:seq"
    @staticmethod
    def k_hist(rid): return f"room:{rid}:history"
    @staticmethod
    def k_pres(rid): return f"room:{rid}:presence"
    @staticmethod
    def k_idem(rid, key): return f"idem:{rid}:{key}"
    @staticmethod
    def channel(rid): return EVENT_CHANNEL_PREFIX + rid

    # ---- salas --------------------------------------------------------
    def ping(self) -> bool:
        return bool(self.r.ping())

    def create_room(self, name: str) -> dict:
        for _ in range(10):
            rid = secrets.token_hex(4)  # id curto (8 hex)
            if self._create_room(keys=[self.k_room(rid), "rooms:index"], args=[rid, name]) == 1:
                return self.get_room(rid)
        raise RuntimeError("não foi possível gerar um id de sala único")

    def get_room(self, rid: str) -> Optional[dict]:
        data = self.r.hgetall(self.k_room(rid))
        if not data:
            return None
        data["created_at"] = int(data["created_at"])
        return data

    def list_rooms(self) -> list:
        ids = self.r.zrange("rooms:index", 0, -1)
        if not ids:
            return []
        pipe = self.r.pipeline(transaction=False)
        for rid in ids:
            pipe.hgetall(self.k_room(rid))
        rooms = []
        for data in pipe.execute():
            if data:
                data["created_at"] = int(data["created_at"])
                rooms.append(data)
        return rooms

    # ---- mensagens ----------------------------------------------------
    @staticmethod
    def fingerprint(user: str, text: str) -> str:
        body = json.dumps({"user": user, "text": text}, sort_keys=True, ensure_ascii=False)
        return hashlib.sha256(body.encode()).hexdigest()

    def send_message(self, rid: str, user: str, text: str, idem_key: Optional[str] = None):
        """Retorna (status, mensagem|None). status: 'no_room' | 'created' | 'replay' | 'conflict'."""
        fp = self.fingerprint(user, text) if idem_key else ""
        status, payload = self._send(
            keys=[self.k_room(rid), self.k_seq(rid), self.k_hist(rid),
                  self.k_idem(rid, idem_key or "-"), self.channel(rid)],
            args=[user, text, self.cfg.history_limit, fp, self.cfg.idempotency_ttl],
        )
        name = {0: "no_room", 1: "created", 2: "replay", 3: "conflict"}[status]
        return name, (json.loads(payload) if payload else None)

    def delete_message(self, rid: str, msg_id: int, user: str):
        """Retorna (status, mensagem|None). status: 'not_found' | 'deleted' | 'forbidden' | 'already'."""
        status, payload = self._delete(
            keys=[self.k_hist(rid), self.k_seq(rid), self.channel(rid)],
            args=[msg_id, user],
        )
        name = {0: "not_found", 1: "deleted", 2: "forbidden", 3: "already"}[status]
        return name, (json.loads(payload) if payload else None)

    def history(self, rid: str, after_seq: int = 0, limit: Optional[int] = None) -> list:
        limit = limit or self.cfg.history_limit
        raw = self.r.zrangebyscore(self.k_hist(rid), f"({after_seq}", "+inf", start=0, num=limit)
        return [json.loads(x) for x in raw]

    def last_seq(self, rid: str) -> int:
        return int(self.r.get(self.k_seq(rid)) or 0)

    def events_since(self, rid: str, after_id: int) -> list:
        """Eventos (message/delete) com id > after_id, em ordem de id, para replay do SSE.

        Cada registro do histórico gera um evento 'message' (id = seq) e, se foi
        apagado, um evento 'delete' (id = deleted_seq). Assim uma exclusão feita
        enquanto o cliente estava desconectado também entra no replay.
        """
        events = []
        for raw in self.r.zrange(self.k_hist(rid), 0, -1):
            rec = json.loads(raw)
            if rec["seq"] > after_id:
                events.append(("message", rec["seq"], rec))
            if rec.get("deleted") and rec.get("deleted_seq", 0) > after_id:
                events.append(("delete", rec["deleted_seq"], rec))
        events.sort(key=lambda e: e[1])
        return events

    # ---- presença -----------------------------------------------------
    def heartbeat(self, rid: str, user: str):
        """Retorna None se a sala não existe; senão True se o usuário acabou de ficar online."""
        res = self._heartbeat(
            keys=[self.k_room(rid), self.k_pres(rid), self.channel(rid), "presence:rooms"],
            args=[user, int(self.cfg.presence_ttl * 1000), rid],
        )
        if res[0] == -1:
            return None
        return res[0] == 1

    def presence(self, rid: str) -> list:
        now_ms = self._now_ms()
        cutoff = now_ms - int(self.cfg.presence_ttl * 1000)
        return self.r.zrangebyscore(self.k_pres(rid), cutoff, "+inf")

    def reap(self) -> int:
        """Marca como offline quem passou do TTL. Seguro para rodar em várias réplicas ao mesmo tempo."""
        total = 0
        ttl_ms = int(self.cfg.presence_ttl * 1000)
        for rid in self.r.smembers("presence:rooms"):
            total += self._reap(
                keys=[self.k_pres(rid), self.channel(rid), "presence:rooms"],
                args=[ttl_ms, rid],
            )
        return total

    def _now_ms(self) -> int:
        sec, usec = self.r.time()
        return sec * 1000 + usec // 1000
