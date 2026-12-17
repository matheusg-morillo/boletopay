#!/usr/bin/env bash
# Stops one service at a time under a running stack and checks the saga copes.
# Needs curl, grep, sed and docker compose. Run `docker compose up -d --wait` first.
set -euo pipefail
cd "$(dirname "$0")"
BASE=${BASE:-http://localhost:8080}
ACCOUNT=${ACCOUNT:-ACC-001}
HAPPY_150_00="34190000090000000000000000000000931380000015000"

# Services this script can leave stopped. Started again on exit, pass or fail.
trap 'docker compose start payment balance settlement mock-settlement >/dev/null 2>&1 || true' EXIT

field() { sed -n "s/.*\"$1\":\"\{0,1\}\([^\",}]*\).*/\1/p" | head -n1; }
say() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }
fail() { say "FAIL [$SCENARIO]: $*"; exit 1; }
newkey() { printf 'chaos-%s-%s' "$1" "$(date +%s%N)"; }

# wait_up <port> [<seconds>]
wait_up() {
  local start=$SECONDS
  until curl -fs --max-time 2 "http://localhost:$1/actuator/health" 2>/dev/null | grep -q '"status":"UP"'; do
    [ $((SECONDS - start)) -lt "${2:-120}" ] || fail ":$1 not UP after ${2:-120}s"
    sleep 1
  done
}

# post <key> -> sets CODE and BODY
post() {
  local out
  out=$(curl -sS --max-time 10 -w '\n%{http_code}' -X POST "$BASE/api/v1/payments" \
    -H 'Content-Type: application/json' -H "Idempotency-Key: $1" \
    -d "{\"code\":\"$HAPPY_150_00\",\"payerAccountId\":\"$ACCOUNT\"}")
  CODE=${out##*$'\n'}
  BODY=${out%$'\n'*}
}

# post_retry <key>: like post, with a 3s grace for a 503. The images set the security property
# networkaddress.cache.negative.ttl=0 (Dockerfile), so payment resolves balance again as soon as it
# is back and the first POST should pass. Without it the JDK kept the NXDOMAIN cached for 10s.
# Prints how many retries were needed, so a regression shows up in the output.
post_retry() {
  local start=$SECONDS retries=0
  post "$1"
  while [ "$CODE" = 503 ] && [ $((SECONDS - start)) -lt 3 ]; do sleep 1; retries=$((retries + 1)); post "$1"; done
  [ "$CODE" != 503 ] || fail "payment still answers 503 after 3s: $BODY"
  say "  POST answered $CODE after $retries retries"
}

# status <wf> -> sets CODE and BODY (CODE=000 when payment is unreachable)
status() {
  local out
  out=$(curl -sS --max-time 5 -w '\n%{http_code}' "$BASE/api/v1/payments/status?workflowId=$1" 2>/dev/null) || out=$'\n000'
  CODE=${out##*$'\n'}
  BODY=${out%$'\n'*}
}

# poll <wf> <state> <seconds>: waits for the saga to reach <state>
poll() {
  local wf=$1 want=$2 limit=$3 last="" cur start=$SECONDS
  while :; do
    status "$wf"
    cur=$(printf '%s' "$BODY" | field status)
    [ "$CODE" = 200 ] || cur="(http $CODE)"
    if [ "$cur" != "$last" ]; then say "  $wf -> $cur"; last=$cur; fi
    [ "$cur" = "$want" ] && return 0
    [ $((SECONDS - start)) -lt "$limit" ] || fail "no $want within ${limit}s (last: $cur)"
    sleep 1
  done
}

# wait_reservation <wf> <state> <seconds>: DONE is written before balance applies the
# CaptureReservation the orchestrator queued in the same transaction, so the reservation catches
# up a moment later.
wait_reservation() {
  local wf=$1 want=$2 limit=$3 res start=$SECONDS
  while :; do
    status "$wf"
    res=$(printf '%s' "$BODY" | field reservation)
    [ "$res" = "$want" ] && { say "  reservation $want after $((SECONDS - start))s"; return 0; }
    [ $((SECONDS - start)) -lt "$limit" ] || fail "reservation not $want within ${limit}s: $BODY"
    sleep 1
  done
}

# hold_for <wf> <state> <seconds>: the saga must stay in <state> and keep funds HELD
hold_for() {
  local wf=$1 want=$2 limit=$3 cur res start=$SECONDS
  while [ $((SECONDS - start)) -lt "$limit" ]; do
    status "$wf"
    cur=$(printf '%s' "$BODY" | field status); res=$(printf '%s' "$BODY" | field reservation)
    [ "$cur" = "$want" ] || fail "left $want for $cur after $((SECONDS - start))s"
    [ "$res" = HELD ] || fail "reservation is $res while parked in $want, expected HELD"
    sleep 1
  done
  say "  stayed $want with reservation HELD for ${limit}s"
}

account_cents() {
  docker compose exec -T postgres psql -U boletopay -d balance -tAc \
    "select balance_cents from account where id='$ACCOUNT'" | tr -d '[:space:]'
}

begin() { SCENARIO=$1; SCENARIO_START=$SECONDS; say "$1"; }
end() { say "  done in $((SECONDS - SCENARIO_START))s"; }

SCENARIO=0
say "0. waiting for the four services"
for port in 8080 8081 8082 8083; do wait_up "$port"; done

begin "1. balance down at the door"
docker compose stop balance >/dev/null
KEY=$(newkey 1)
post "$KEY"
[ "$CODE" = 503 ] || fail "expected 503 with balance down, got $CODE: $BODY"
printf '%s' "$BODY" | grep -q BALANCE_UNAVAILABLE || fail "no BALANCE_UNAVAILABLE in: $BODY"
say "  503 BALANCE_UNAVAILABLE"
docker compose start balance >/dev/null; wait_up 8081
post_retry "$KEY"
[ "$CODE" = 202 ] || fail "expected 202 resending the same key, got $CODE: $BODY"
WF=$(printf '%s' "$BODY" | field workflowId); [ -n "$WF" ] || fail "no workflowId in: $BODY"
poll "$WF" DONE 60
DONE_WF=$WF
end

begin "2. status survives balance down"
docker compose stop balance >/dev/null
status "$DONE_WF"
[ "$CODE" = 200 ] || fail "expected 200 for status with balance down, got $CODE: $BODY"
printf '%s' "$BODY" | grep -q '"status":"DONE"' || fail "status not DONE in: $BODY"
printf '%s' "$BODY" | grep -q '"reservation":"UNKNOWN"' || fail "reservation not UNKNOWN in: $BODY"
say "  200 DONE, reservation UNKNOWN"
docker compose start balance >/dev/null; wait_up 8081
end

begin "3. settlement down mid-saga"
docker compose stop settlement >/dev/null
post_retry "$(newkey 3)"
[ "$CODE" = 202 ] || fail "expected 202, got $CODE: $BODY"
WF=$(printf '%s' "$BODY" | field workflowId)
poll "$WF" RESERVED_BALANCE 10
# saga.accept-timeout is 30s: observe well inside it, after that the saga parks in SETTLEMENT_UNKNOWN
hold_for "$WF" RESERVED_BALANCE 8
docker compose start settlement >/dev/null; wait_up 8082
poll "$WF" DONE 60
end

begin "4. payment killed after accepting the request"
post_retry "$(newkey 4)"
[ "$CODE" = 202 ] || fail "expected 202, got $CODE: $BODY"
WF=$(printf '%s' "$BODY" | field workflowId)
docker compose kill payment >/dev/null
docker compose start payment >/dev/null; wait_up 8080
poll "$WF" DONE 90
end

begin "5. settlement provider down"
docker compose stop mock-settlement >/dev/null
post_retry "$(newkey 5)"
[ "$CODE" = 202 ] || fail "expected 202, got $CODE: $BODY"
WF=$(printf '%s' "$BODY" | field workflowId)
# Settlement exhausts its retries and reports the outcome unknown (about 5s observed), so the saga
# parks long before saga.accept-timeout (30s).
poll "$WF" SETTLEMENT_UNKNOWN 45
CENTS=$(account_cents)
hold_for "$WF" SETTLEMENT_UNKNOWN 5
[ "$(account_cents)" = "$CENTS" ] || fail "balance moved while parked: $CENTS -> $(account_cents)"
say "  balance $CENTS cents unchanged while parked"
docker compose start mock-settlement >/dev/null; wait_up 8083
poll "$WF" DONE 90
wait_reservation "$WF" CAPTURED 10
[ "$(account_cents)" = "$CENTS" ] || fail "balance moved after capture: $CENTS -> $(account_cents)"
end

say "CHAOS OK"
