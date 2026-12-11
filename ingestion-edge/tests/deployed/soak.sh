#!/usr/bin/env bash
# Long-running, low-rate requests to find intermittent errors, e.g. 5xx caused by
# a CDN reusing connections the load balancer already closed. Gaps between
# requests vary so idle connections of different ages get reused.
# See docs/ingestion-edge/testing-deployed.md.
#
# Usage: soak.sh [-H host] [-D direct_host] [-t seconds] [-g max_gap] [-o out.csv]
#   -H  host to test (default: incoming.telemetry.allizom.org)
#   -D  optional host to send the same requests to, to tell whether errors are
#       specific to one path
#   -t  total duration in seconds (default: 3600)
#   -g  maximum gap between requests in seconds (default: 700, above common
#       idle timeouts of 600-620 s)
#   -o  CSV with one row per request (default: soak-<run>.csv)
set -euo pipefail

HOST="incoming.telemetry.allizom.org"
DIRECT_HOST=""
DURATION=3600
MAX_GAP=700
RUN="soak-$(date -u +%Y%m%d-%H%M)"
OUT=""
while getopts "H:D:t:g:o:" opt; do
  case "$opt" in
    H) HOST="$OPTARG" ;;
    D) DIRECT_HOST="$OPTARG" ;;
    t) DURATION="$OPTARG" ;;
    g) MAX_GAP="$OPTARG" ;;
    o) OUT="$OPTARG" ;;
    *) sed -n '2,15p' "$0"; exit 2 ;;
  esac
done
OUT="${OUT:-$RUN.csv}"

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
printf '{"test": "%s"}' "$RUN" >"$TMP/small"
head -c 500000 /dev/urandom >"$TMP/large"

# gaps: mostly short, sometimes long, so both busy and idle connections are used
next_gap() {
  if ((RANDOM % 4 == 0)); then
    echo $((RANDOM % MAX_GAP + 1))
  else
    echo $((RANDOM % 30 + 1))
  fi
}

# send <label> <host> <gap>; appends a CSV row
send() {
  local label="$1" host="$2" gap="$3" body="small" headers status time
  ((RANDOM % 5 == 0)) && body="large"
  headers="$TMP/headers"
  read -r status time < <(curl -4 -s -o /dev/null -D "$headers" -m 120 \
    -w "%{http_code} %{time_total}\n" -X POST --data-binary @"$TMP/$body" \
    -H "X-Debug-ID: $RUN/$label" \
    "https://$host/submit/telemetry/$(uuidgen)/edge-test/Firefox/77.0a1/default/20200415104457?v=4" \
    || echo "000 0")
  # CDN node that served the request, if any, to correlate with CDN logs
  served_by=$(grep -i '^x-served-by:' "$headers" 2>/dev/null | cut -d' ' -f2 | tr -d '\r' || true)
  printf '%s,%s,%s,%s,%s,%s,%s\n' "$(date -u +%FT%TZ)" "$label" "$gap" "$body" \
    "$status" "$time" "$served_by" >>"$OUT"
  if [[ "$status" != 200 ]]; then
    printf '%s  %-6s %s after %ss idle (%s body, %s)\n' "$(date -u +%T)" "$label" "$status" \
      "$gap" "$body" "${served_by:-no served-by}"
  fi
}

echo "time,path,gap_seconds,body,status,time_total,served_by" >"$OUT"
echo "RUN=$RUN HOST=$HOST${DIRECT_HOST:+ DIRECT_HOST=$DIRECT_HOST} for ${DURATION}s, writing $OUT"
echo "Non-200 responses:"

end=$((SECONDS + DURATION))
gap=0
while ((SECONDS < end)); do
  send main "$HOST" "$gap"
  if [[ -n "$DIRECT_HOST" ]]; then send direct "$DIRECT_HOST" "$gap"; fi
  gap=$(next_gap)
  ((SECONDS + gap < end)) || break
  sleep "$gap"
done

echo
echo "Summary (path, status, count):"
tail -n +2 "$OUT" | cut -d, -f2,5 | sort | uniq -c | awk '{print "  " $2 " " $1}' | tr ',' ' '
echo "Non-200 by gap: long gaps (>= 300s) with errors point at idle connection reuse."
awk -F, 'NR > 1 && $5 != 200 {print "  " $2 " " $5 " gap=" $3 "s body=" $4 " " $7}' "$OUT"
