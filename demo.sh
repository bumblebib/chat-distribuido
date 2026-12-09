#!/usr/bin/env bash
# Demonstração de ponta a ponta pela linha de comando.
#
#   ./demo.sh                                   # duas cópias locais (scripts/run_local.sh)
#   ./demo.sh http://127.0.0.1:5001 http://127.0.0.1:5002
#   ./demo.sh http://localhost:8080 http://localhost:8080   # no K8s: o Service balanceia entre os Pods
#
# Fluxo: criar sala -> abrir duas conexões SSE -> enviar mensagens por uma delas ->
# verificar o recebimento pela outra -> excluir uma mensagem -> enviar heartbeats ->
# aguardar o evento de usuário offline.
# Requer: curl e jq.   Sai com código != 0 se alguma verificação falhar.
set -euo pipefail

A="${1:-http://127.0.0.1:5001}"
B="${2:-http://127.0.0.1:5002}"
OFFLINE_WAIT="${OFFLINE_WAIT:-70}"     # segundos máximos esperando o "offline" (TTL padrão = 30 s)

command -v jq >/dev/null || { echo "jq é necessário" >&2; exit 1; }
TMP="$(mktemp -d)"
PIDS=()
cleanup() { for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done; rm -rf "$TMP"; }
trap cleanup EXIT

step() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
ok()   { printf '   \033[32m✔\033[0m %s\n' "$*"; }
fail() { printf '   \033[31m✘ %s\033[0m\n' "$*" >&2; exit 1; }
json() { curl -sS -H 'Content-Type: application/json' "$@"; }

# eventos de um arquivo SSE como linhas JSON: {"type":..., "id":..., "data":{...}}
events() {
  awk -v RS='\n\n' '{ t="message"; i="null"; d="";
        n=split($0, L, "\n");
        for (k=1;k<=n;k++) { if (L[k] ~ /^event: /) t=substr(L[k],8);
                             else if (L[k] ~ /^id: /) i=substr(L[k],5);
                             else if (L[k] ~ /^data: /) d=substr(L[k],7); }
        if (d != "") printf "{\"type\":\"%s\",\"id\":%s,\"data\":%s}\n", t, i, d }' "$1"
}
# espera até que o jq-filter aplicado aos eventos do arquivo devolva um valor não vazio
wait_event() {  # arquivo, filtro jq (retorna true/false), timeout, descrição
  local file="$1" filter="$2" timeout="$3" what="$4" waited=0
  while :; do
    if [ "$(events "$file" | jq -s "$filter")" = "true" ]; then return 0; fi
    [ "$waited" -ge $((timeout * 10)) ] && fail "tempo esgotado esperando: $what"
    sleep 0.1; waited=$((waited + 1))
  done
}
wait_connected() { for _ in $(seq 1 50); do grep -q ': connected' "$1" 2>/dev/null && return 0; sleep 0.1; done; fail "SSE não conectou ($1)"; }

step "0. Verificando as duas cópias"
curl -sf "$A/healthz" >/dev/null || fail "$A não responde (suba com ./scripts/run_local.sh)"
curl -sf "$B/healthz" >/dev/null || fail "$B não responde"
REP_A=$(curl -sS "$A/info" | jq -r .replica); REP_B=$(curl -sS "$B/info" | jq -r .replica)
ok "A = $A (réplica: $REP_A)   B = $B (réplica: $REP_B)"
TTL=$(curl -sS "$A/info" | jq -r .presence_ttl)

step "1. Criando a sala (via A)"
ROOM=$(json -X POST "$A/rooms" -d '{"name":"demo"}' | jq -r .id)
[ -n "$ROOM" ] && [ "$ROOM" != null ] || fail "sala não criada"
ok "sala criada: $ROOM"
[ "$(curl -sS "$B/rooms" | jq --arg r "$ROOM" '[.rooms[].id] | index($r) != null')" = true ] \
  && ok "a sala já aparece na listagem da cópia B (estado compartilhado)" || fail "sala não visível em B"

step "2. Abrindo duas conexões SSE simultâneas (uma em A, outra em B)"
curl -sN "$A/rooms/$ROOM/events" > "$TMP/a.sse" 2>/dev/null & PIDS+=($!)
curl -sN "$B/rooms/$ROOM/events" > "$TMP/b.sse" 2>/dev/null & PIDS+=($!)
wait_connected "$TMP/a.sse"; wait_connected "$TMP/b.sse"
ok "stream A e stream B conectados"

step "3. Enviando 3 mensagens pela cópia A (a 2ª com retentativa idempotente)"
json -X POST "$A/rooms/$ROOM/messages" -H 'Idempotency-Key: demo-1' -d '{"user":"ana","text":"olá da cópia A"}' | jq -c '{seq,user,text}'
R1=$(json -o /dev/null -w '%{http_code}' -X POST "$A/rooms/$ROOM/messages" -H 'Idempotency-Key: demo-2' -d '{"user":"ana","text":"esta será apagada"}')
R2=$(json -o /dev/null -w '%{http_code}' -X POST "$A/rooms/$ROOM/messages" -H 'Idempotency-Key: demo-2' -d '{"user":"ana","text":"esta será apagada"}')
[ "$R1" = 201 ] && [ "$R2" = 200 ] && ok "retentativa com a mesma Idempotency-Key: 201 e depois 200 (sem duplicar)" || fail "idempotência: $R1/$R2"
CODE=$(json -o /dev/null -w '%{http_code}' -X POST "$A/rooms/$ROOM/messages" -H 'Idempotency-Key: demo-2' -d '{"user":"ana","text":"outro corpo"}')
[ "$CODE" = 422 ] && ok "mesma chave com corpo diferente: 422" || fail "esperava 422, veio $CODE"
json -X POST "$A/rooms/$ROOM/messages" -d '{"user":"ana","text":"fim"}' | jq -c '{seq,user,text}'

step "4. Verificando o recebimento pela cópia B"
wait_event "$TMP/b.sse" '[.[] | select(.type=="message")] | length == 3' 5 "3 mensagens no stream B"
events "$TMP/b.sse" | jq -c 'select(.type=="message") | {id, user: .data.user, text: .data.text}'
[ "$(events "$TMP/b.sse" | jq -s '[.[] | select(.type=="message") | .id] == [1,2,3]')" = true ] \
  && ok "B recebeu as 3 mensagens, em ordem, com id = número de sequência" || fail "ids inesperados em B"
[ "$(events "$TMP/a.sse" | jq -s '[.[] | select(.type=="message")] | length')" = 3 ] && ok "A também recebeu as 3 (a própria cópia e a outra entregam igual)"

step "5. Excluindo a mensagem 2"
CODE=$(json -o /dev/null -w '%{http_code}' -X DELETE "$B/rooms/$ROOM/messages/2" -H 'X-User: bia')
[ "$CODE" = 403 ] && ok "outro usuário (bia) não pode excluir: 403" || fail "esperava 403, veio $CODE"
json -X DELETE "$B/rooms/$ROOM/messages/2" -H 'X-User: ana' | jq -c '{seq,deleted,text}'
wait_event "$TMP/a.sse" '[.[] | select(.type=="delete" and .data.seq==2)] | length == 1' 5 "evento delete no stream A"
wait_event "$TMP/b.sse" '[.[] | select(.type=="delete" and .data.seq==2)] | length == 1' 5 "evento delete no stream B"
ok "exclusão (feita via B) propagada em tempo real aos dois streams"
[ "$(curl -sS "$A/rooms/$ROOM/messages" | jq '[.messages[] | select(.seq==2)] | .[0] | .deleted == true and .text == ""')" = true ] \
  && ok "no histórico a mensagem 2 continua na posição, marcada como apagada (tombstone)" || fail "tombstone ausente"

step "6. Heartbeats do usuário 'carol' (alternando entre A e B) e depois silêncio"
for i in 1 2 3; do
  json -X POST "$A/rooms/$ROOM/heartbeat" -d '{"user":"carol"}' | jq -c '{user,new}'
  sleep 1
  json -X POST "$B/rooms/$ROOM/heartbeat" -d '{"user":"carol"}' >/dev/null
  sleep 1
done
wait_event "$TMP/b.sse" '[.[] | select(.type=="presence" and .data.user=="carol" and .data.status=="online")] | length == 1' 5 "carol online no stream B"
ok "carol apareceu como online (um único evento, apesar de 6 heartbeats)"
echo "   presença em A: $(curl -sS "$A/rooms/$ROOM/presence" | jq -c .users)   em B: $(curl -sS "$B/rooms/$ROOM/presence" | jq -c .users)"

step "7. Parando os heartbeats e aguardando o evento 'offline' (TTL = ${TTL}s)"
START=$(date +%s)
OFFLINE='[.[] | select(.type=="presence" and .data.user=="carol" and .data.status=="offline")] | length == 1'
wait_event "$TMP/a.sse" "$OFFLINE" "$OFFLINE_WAIT" "carol offline no stream A"
wait_event "$TMP/b.sse" "$OFFLINE" "$OFFLINE_WAIT" "carol offline no stream B"
ok "carol ficou offline após ~$(( $(date +%s) - START ))s sem heartbeat; os dois streams foram notificados"
sleep 6   # margem para detectar uma notificação duplicada vinda de outra cópia
for f in a b; do
  N=$(events "$TMP/$f.sse" | jq -s '[.[] | select(.type=="presence" and .data.user=="carol" and .data.status=="offline")] | length')
  [ "$N" = 1 ] || fail "stream ${f^^}: evento offline emitido $N vezes (esperado 1)"
done
ok "o evento offline foi emitido exatamente uma vez por stream"
echo "   presença final: $(curl -sS "$B/rooms/$ROOM/presence" | jq -c .users)"

printf '\n\033[1;32mDEMO COMPLETA: todas as verificações passaram.\033[0m\n'
