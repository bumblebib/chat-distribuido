# Chat em tempo real distribuído — Flask + Redis + SSE + Kubernetes

Projeto final de Sistemas Distribuídos. Uma mensagem enviada a uma réplica da aplicação chega aos
usuários conectados a **todas** as outras réplicas, em tempo real, mesmo com a aplicação escalada
horizontalmente. Exclusões e presença seguem o mesmo caminho.

## Arquitetura

```
 Clientes (navegador / curl)
            |
      Service "chat"
        /        \
  Pod chat-1    Pod chat-2   ...   (Deployment + HPA)   ← Flask (API + SSE + presença)
        \        /
      Service "redis"
            |
        Pod redis                                       ← estado compartilhado + Pub/Sub
```

Caminho de uma mensagem:

1. O cliente envia `POST /rooms/{id}/messages` a uma réplica qualquer.
2. A réplica executa **um único script Lua** no Redis que atribui a sequência, grava no histórico
   (e apara o excedente), registra a chave de idempotência e publica o evento em `chat:events:{sala}`.
3. **Todas** as réplicas recebem o evento (cada uma tem uma assinatura `PSUBSCRIBE chat:events:*`)
   e o repassam, por SSE, às conexões que atendem.
4. O cliente descarta eventos cujo `id` já recebeu. Em reconexão, o servidor reenvia o que faltou.

### Estruturas no Redis

| Chave | Tipo | Conteúdo |
|---|---|---|
| `rooms:index` | ZSET | ids das salas (score = criação) |
| `room:{id}` | HASH | `id`, `name`, `created_at` |
| `room:{id}:seq` | STRING | contador de sequência da sala |
| `room:{id}:history` | ZSET | score = `seq`, membro = JSON da mensagem (tamanho fixo) |
| `room:{id}:presence` | ZSET | score = timestamp do último heartbeat, membro = usuário |
| `presence:rooms` | SET | salas com alguém em presença (o varredor só olha estas) |
| `idem:{sala}:{chave}` | HASH | `fp` (hash do corpo) + `msg`, com TTL |
| `chat:events:{id}` | Pub/Sub | eventos `message`, `delete`, `presence` |

## Decisões de projeto

**Atomicidade no envio (script Lua).** Sequência + gravação + aparo + idempotência + publicação rodam
dentro de um `EVAL`; o Redis não intercala outros comandos no meio. Ou acontece tudo, ou nada — não há
evento publicado sem mensagem no histórico, nem mensagem gravada sem evento. Escolhi Lua em vez de
`MULTI/EXEC` porque o número de sequência (resultado do `INCR`) precisa entrar no corpo da mensagem
antes de gravar e publicar, o que uma transação não permite. O relógio usado é o do próprio Redis
(`TIME`), evitando divergência entre réplicas.

**SSE.** `GET /rooms/{id}/events` responde `text/event-stream`; cada evento traz `id:` (sequência),
`event:` (`message`, `delete` ou `presence`) e `data:` (JSON).
- `?after_seq=N` na primeira conexão (ou `Last-Event-ID` em reconexões, que tem prioridade) → replay dos
  eventos com id > N antes de seguir ao vivo. Sem nenhum dos dois, a conexão é *só ao vivo*.
- A réplica assina o Pub/Sub **antes** de ler o histórico e filtra por id, então nenhum evento cai na
  brecha entre replay e ao vivo, e nenhum chega duplicado (há teste disso).
- Eventos `presence` não têm `id` (não entram no replay): ao conectar, o cliente recebe um *snapshot*.
- Keep-alive (`: ping`) a cada 15 s. Cliente lento (fila cheia) tem a conexão encerrada e reconecta
  sozinho; se a réplica perder a conexão com o Redis, ao voltar ela também manda os clientes reconectarem
  (replay recupera o que faltou).

**Exclusão (tombstone).** A mensagem permanece no histórico na mesma posição, com `deleted: true` e
`text: ""`. A exclusão recebe **um id novo na sequência da sala** (`deleted_seq`) — é isso que a
torna replayável para quem reconectar. Consequência a conhecer: cada exclusão consome um número da
sequência, então, **depois de exclusões**, os `seq` das mensagens deixam de ser contíguos (ex.: 1, 2, 3,
5). Sem exclusões — como no teste de carga — a sequência é contígua. Apenas o autor pode excluir
(identidade informada por `X-User`, `?user=` ou corpo JSON; sem autenticação, como pedido).
O `msg_id` da rota é o `seq` da mensagem.

**Presença.** Heartbeat a cada 10 s (`POST /rooms/{id}/heartbeat`, corpo `{"user": "..."}`); sem
heartbeat por mais de 30 s → offline. ZSET com score = timestamp. Todas as réplicas rodam a varredura
em segundo plano, mas ela é um script Lua atômico: **só quem de fato executa o `ZREM` publica o
"offline"**, então a notificação sai uma única vez, sem lock distribuído (testado com duas réplicas
varrendo a cada 0,2 s).

**Idempotência.** `Idempotency-Key` (TTL de 24 h por padrão, escopo por sala). Mesma chave + mesmo corpo →
mesma mensagem, sem duplicar (resposta `200` com `Idempotent-Replayed: true`; a criação original é `201`,
por isso "nº de respostas 201 == nº armazenado"). Mesma chave + corpo diferente → `422`. A verificação e
a criação estão no mesmo script Lua, então requisições concorrentes com a mesma chave criam exatamente uma
mensagem (testado com 40 requisições em duas réplicas) — mesmo efeito do `SET NX` sugerido.

**Redis como ponto único de falha (aceito, documentado).** Um Pod Redis, `Recreate`, com AOF em `emptyDir`.
- *Durante a queda:* `POST/DELETE/heartbeat` e as leituras respondem `503`; `/healthz` (readiness) falha e
  as réplicas saem do Service; `/livez` (liveness) **não** consulta o Redis, então o Kubernetes não reinicia
  os Pods à toa. As conexões SSE abertas permanecem, mas sem eventos novos.
- *Na volta:* cada réplica reassina o Pub/Sub e os clientes SSE são mandados reconectar, recuperando o que
  faltou por replay. Se o Pod do Redis for *recriado*, o `emptyDir` se perde (estado zerado); reinício só do
  container preserva os dados via AOF. Para alta disponibilidade seria preciso Redis com réplica + Sentinel
  (ou um PVC), fora do escopo mínimo.

## Rotas

| Método | Rota | Descrição |
|---|---|---|
| POST | `/rooms` | cria sala `{"name"}` → `201` com id curto |
| GET | `/rooms` | lista salas |
| POST | `/rooms/{id}/messages` | envia `{"user","text"}` (aceita `Idempotency-Key`) |
| GET | `/rooms/{id}/messages?after_seq=N&limit=M` | histórico (mensagens com seq > N) |
| DELETE | `/rooms/{id}/messages/{msg_id}` | exclusão lógica (só o autor) |
| POST | `/rooms/{id}/heartbeat` | presença `{"user"}` |
| GET | `/rooms/{id}/presence` | usuários online |
| GET | `/rooms/{id}/events` | stream SSE |
| GET | `/`, `/info`, `/healthz`, `/livez` | interface web, nome da réplica, readiness, liveness |

Toda resposta traz o cabeçalho `X-Replica` (nome do Pod) — útil na demonstração para ver quem atendeu.

## Como rodar

### 1. Local, duas cópias + um Redis (validação antes do Kubernetes)

```bash
pip install -r requirements-dev.txt
./scripts/run_local.sh        # Redis (local ou Docker) + Flask em :5001 e :5002
./demo.sh                     # em outro terminal (precisa de curl e jq)
```

Abra `http://127.0.0.1:5001` e `http://127.0.0.1:5002` em duas abas, entre na mesma sala com nomes
diferentes e converse: as mensagens, exclusões e a lista de online aparecem nos dois lados.

### 2. Testes automatizados

```bash
pytest                         # precisa de redis-server no PATH (o teste sobe um descartável)
```

37 testes: API REST, idempotência (inclui concorrência e TTL), carga, SSE entre réplicas, replay,
presença/offline único e estrutura dos manifestos. Os testes de carga disparam 300–400 envios em paralelo
em duas réplicas e verificam: sequências armazenadas sem lacunas nem duplicatas (com e sem trimming do
histórico), e nº de respostas `201` == nº de mensagens armazenadas (também com retentativas simultâneas).

### 3. Kubernetes (kind)

```bash
docker build -t chat-sd:1.0 .
kind create cluster --name chat
kind load docker-image chat-sd:1.0 --name chat
kubectl apply -k k8s/          # ConfigMap, Redis (Deployment+Service), chat (Deployment+Service), HPA
kubectl get pods -w            # 2 Pods chat + 1 Pod redis
kubectl port-forward svc/chat 8080:80
./demo.sh http://localhost:8080 http://localhost:8080
```

O `port-forward` fala com um único Pod; para ver réplicas distintas, faça `port-forward` direto em dois
Pods (`kubectl port-forward pod/<chat-xxx> 5001:5000` e `... 5002:5000`) e rode
`./demo.sh http://localhost:5001 http://localhost:5002`.

O **HPA** exige o metrics-server (`kubectl top pods` deve funcionar; no kind, instale-o e use
`--kubelet-insecure-tls`). O manifesto é aplicado junto com os demais; a demonstração de escalonamento
não é obrigatória.

**Por que kind:** sobe um cluster Kubernetes real dentro do Docker, com vários nós se quisermos, sem custo
e sem VM — comporta múltiplas réplicas do Flask e o HPA. (Registrem aqui a justificativa final se usarem
k3s ou Minikube.)

### Manifestos (`k8s/`)

| Arquivo | Conteúdo |
|---|---|
| `configmap.yaml` | `REDIS_URL=redis://redis:6379/0` (nome do Service), `HISTORY_LIMIT`, TTLs |
| `redis.yaml` | Deployment do Redis em Pod **próprio** (não é sidecar) + Service `redis` |
| `chat.yaml` | Deployment `chat` (2 réplicas, probes de readiness/liveness) + Service `chat` |
| `hpa.yaml` | HPA por CPU (60%, 2 a 6 réplicas) |

## Versões

| Componente | Versão |
|---|---|
| Python | 3.13 (imagem `python:3.13-slim`; desenvolvido e testado em 3.13.18) |
| Flask / Werkzeug | 3.1.3 / 3.1.9 |
| redis-py | 8.1.0 |
| gunicorn | 27.0.1 |
| Redis | imagem `redis:7.4-alpine` nos manifestos (testes locais rodaram em 7.0.15) |
| Docker | Docker Engine 29.9.3 |
| Kubernetes / kind | kubectl 1.37.4; kind 0.30.0 (ferramentas locais provisórias em `/tmp/chat-tools`) |

## Estrutura do repositório

```
app/            config.py, store.py (Redis + Lua), hub.py (Pub/Sub→SSE, varredor), __init__.py (rotas), static/index.html
tests/          API, idempotência, carga, tempo real, manifestos
k8s/            manifestos
scripts/        run_local.sh
demo.sh         fluxo completo pela linha de comando
Dockerfile      gunicorn (gthread: 2 workers × 100 threads por Pod)
```

## Limitações conhecidas

- Cada conexão SSE ocupa uma thread (gunicorn `gthread`); o limite por Pod é ~200 conexões simultâneas.
  Para muito mais, trocar por worker assíncrono (gevent) ou ASGI.
- Reduzir réplicas (HPA, deploy) derruba as conexões SSE daquele Pod; os clientes reconectam e fazem replay.
- A identidade é só um nome (sem autenticação), como especificado; qualquer um pode se passar por outro.
- A consulta de histórico (`after_seq`) devolve mensagens com seq > N; exclusões de mensagens mais antigas
  só chegam pelo stream SSE (replay), não pela rota REST.
