#!/usr/bin/env bash
# End-to-end tour against a running stack. Needs only curl, grep, sed.
set -euo pipefail
BASE=${BASE:-http://localhost:8080}
ACCOUNT=${ACCOUNT:-ACC-001}

HAPPY_150_00="34190000090000000000000000000000931380000015000"
REJECT_150_66="34190000090000000000000000000000131380000015066"
PARK_150_77="34190000090000000000000000000000431380000015077"
RESEND_150_88="34190000090000000000000000000000831380000015088"

newkey() { cat /proc/sys/kernel/random/uuid; }
field() { sed -n "s/.*\"$1\":\"\{0,1\}\([^\",}]*\).*/\1/p" | head -n1; }
say() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }

# pay <code> <key> -> sets WF to workflowId
pay() {
  local out
  out=$(curl -sS -X POST "$BASE/api/v1/payments" -H 'Content-Type: application/json' \
    -H "Idempotency-Key: $2" -d "{\"code\":\"$1\",\"payerAccountId\":\"$ACCOUNT\"}")
  WF=$(printf '%s' "$out" | field workflowId)
  [ -n "$WF" ] || { say "payment failed: $out"; exit 1; }
}

# poll <workflowId> <terminal> [<also-print-state>]
poll() {
  local wf=$1 want=$2 last="" cur body start=$SECONDS
  while :; do
    body=$(curl -sS "$BASE/api/v1/payments/status?workflowId=$wf")
    cur=$(printf '%s' "$body" | field status)
    if [ "$cur" != "$last" ]; then say "  $wf -> $cur"; last=$cur; fi
    [ "$cur" = "$want" ] && { POLLED_BODY=$body; ELAPSED=$((SECONDS - start)); return 0; }
    if [ $((SECONDS - start)) -ge 60 ]; then say "timeout waiting for $want (last: $cur)"; exit 1; fi
    sleep 1
  done
}

say "0. waiting for the four services"
for port in 8080 8081 8082 8083; do
  start=$SECONDS
  until curl -fs "http://localhost:$port/actuator/health" | grep -q '"status":"UP"'; do
    if [ $((SECONDS - start)) -ge 120 ]; then say "port $port not UP after 120s"; exit 1; fi
    sleep 1
  done
  say "  :$port UP"
done

say "1. inquiry HAPPY_150_00"
curl -sS --fail-with-body "$BASE/api/v1/boletos?code=$HAPPY_150_00"; echo

say "2. pay HAPPY_150_00"
KEY2=$(newkey); pay "$HAPPY_150_00" "$KEY2"; WF2=$WF
poll "$WF2" DONE

say "3. pay REJECT_150_66"
pay "$REJECT_150_66" "$(newkey)"
poll "$WF" REJECTED

say "4. pay PARK_150_77 (accepted but the POST hangs, parks, the first query finds it SETTLED)"
pay "$PARK_150_77" "$(newkey)"
poll "$WF" DONE
say "  PARK_150_77 reached DONE in ${ELAPSED}s"
printf '%s' "$POLLED_BODY" | grep -o 'SETTLEMENT_OUTCOME_UNKNOWN' | head -n1 || { say "SETTLEMENT_OUTCOME_UNKNOWN not seen in history"; exit 1; }

say "5. pay RESEND_150_88 (POST refused, parks, query says NEVER_SEEN, resend)"
pay "$RESEND_150_88" "$(newkey)"
poll "$WF" DONE
say "  RESEND_150_88 reached DONE in ${ELAPSED}s"
COUNT=$(printf '%s' "$POLLED_BODY" | field resendCount)
say "  resendCount=${COUNT:-0} attempts=$(printf '%s' "$POLLED_BODY" | field attempts)"
[ "${COUNT:-0}" -ge 1 ] || { say "expected resendCount >= 1, got ${COUNT:-0}"; exit 1; }
printf '%s' "$POLLED_BODY" | grep -q 'SETTLEMENT_OUTCOME_UNKNOWN' || { say "SETTLEMENT_OUTCOME_UNKNOWN not seen in history"; exit 1; }

say "6. replay step 2 with same key"
out=$(curl -sS -X POST "$BASE/api/v1/payments" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $KEY2" -d "{\"code\":\"$HAPPY_150_00\",\"payerAccountId\":\"$ACCOUNT\"}")
REPLAY=$(printf '%s' "$out" | field workflowId)
[ "$REPLAY" = "$WF2" ] || { say "replay returned $REPLAY, expected $WF2"; exit 1; }
say "  same workflowId $REPLAY"
say "SMOKE OK"
