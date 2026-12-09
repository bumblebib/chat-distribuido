"""Configuração da aplicação, lida de variáveis de ambiente (ConfigMap no K8s)."""
import os
import socket
from dataclasses import dataclass, field


def _env_int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _env_float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


@dataclass
class Config:
    # Endereço do Redis. No Kubernetes aponta para o *Service* "redis".
    redis_url: str = field(default_factory=lambda: os.environ.get("REDIS_URL", "redis://localhost:6379/0"))
    # Tamanho fixo do histórico de cada sala (mensagens mais antigas são descartadas).
    history_limit: int = field(default_factory=lambda: _env_int("HISTORY_LIMIT", 200))
    # Presença: heartbeat esperado a cada 10 s; sem heartbeat por > TTL => offline.
    presence_ttl: float = field(default_factory=lambda: _env_float("PRESENCE_TTL", 30))
    # Intervalo da varredura em segundo plano que marca usuários expirados como offline.
    reaper_interval: float = field(default_factory=lambda: _env_float("REAPER_INTERVAL", 5))
    # Tempo de vida das chaves de idempotência (segundos).
    idempotency_ttl: int = field(default_factory=lambda: _env_int("IDEMPOTENCY_TTL", 86400))
    # Intervalo de comentários keep-alive no stream SSE (segundos).
    sse_keepalive: float = field(default_factory=lambda: _env_float("SSE_KEEPALIVE", 15))
    # Tamanho da fila de eventos por conexão SSE; se encher, a conexão é fechada
    # e o cliente reconecta (o replay a partir do Last-Event-ID recupera o que faltou).
    sse_queue_size: int = field(default_factory=lambda: _env_int("SSE_QUEUE_SIZE", 1000))
    # Nome da réplica (hostname do Pod), exposto em X-Replica e em /info.
    replica_name: str = field(
        default_factory=lambda: os.environ.get("REPLICA_NAME") or os.environ.get("HOSTNAME") or socket.gethostname()
    )
    # Limites de validação.
    max_room_name: int = 60
    max_user_name: int = 32
    max_text: int = 2000
