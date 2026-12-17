#!/usr/bin/env bash
# Long-running, low-rate requests to find intermittent errors, e.g. 5xx caused by
# a CDN reusing connections the load balancer already closed. Every fourth gap
# is a long one, taken in order from a list of idle times around common idle
# timeouts (600-620 s), so each run covers them; the other gaps are 1-30 s.
# With -c, requests are sent at a fixed gap instead, e.g. during a deploy or
# restart. Every request has a unique X-Debug-ID (<run>/<path>-<n>-g<idle
# seconds>), so soak.sql can find lost and duplicated requests.
# See docs/ingestion-edge/testing-deployed.md.
#
# Usage: soak.sh [-H host] [-D direct_host] [-t seconds] [-l long_gaps] [-c gap] [-o out.csv]
#   -H  host to test (default: incoming.telemetry.allizom.org)
#   -D  optional host to send the same requests to, to tell whether errors are
#       specific to one path
#   -t  total duration in seconds (default: 5400, enough for each long gap once)
#   -l  long gaps in seconds, space separated, used in order and repeated
#       (default: "300 590 605 615 625 700 900")
#   -c  fixed gap between requests in seconds, instead of varying gaps
#   -o  CSV with one row per request (default: soak-<run>.csv)
set -euo pipefail

HOST="incoming.telemetry.allizom.org"
DIRECT_HOST=""
DURATION=5400
LONG_GAPS="300 590 605 615 625 700 900"
FIXED_GAP=""
RUN="soak-$(date -u +%Y%m%d-%H%M)"
OUT=""
while getopts "H:D:t:l:c:o:" opt; do
  case "$opt" in
    H) HOST="$OPTARG" ;;
    D) DIRECT_HOST="$OPTARG" ;;
    t) DURATION="$OPTARG" ;;
    l) LONG_GAPS="$OPTARG" ;;
    c) FIXED_GAP="$OPTARG" ;;
    o) OUT="$OPTARG" ;;
    *) sed -n '2,20p' "$0"; exit 2 ;;
  esac
done
OUT="${OUT:-$RUN.csv}"
UA="edge-test/$RUN"
SEQ=0
read -r -a LONG <<<"$LONG_GAPS"
GAPS_SENT=0

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
printf '{"test": "%s"}' "$RUN" >"$TMP/small"
head -c 500000 /dev/urandom >"$TMP/large"

# gaps: mostly short, every fourth one long, so both busy and idle connections
# are used; sets GAP (not echoed, since a subshell would lose GAPS_SENT)
next_gap() {
  GAPS_SENT=$((GAPS_SENT + 1))
  if [[ -n "$FIXED_GAP" ]]; then
    GAP="$FIXED_GAP"
  elif ((GAPS_SENT % 4 == 0)); then
    GAP="${LONG[$(((GAPS_SENT / 4 - 1) % ${#LONG[@]}))]}"
  else
    GAP=$((RANDOM % 30 + 1))
  fi
}

# send <label> <host> <gap>; appends a CSV row
send() {
  local label="$1" host="$2" gap="$3" body="small" headers status time
  ((RANDOM % 5 == 0)) && body="large"
  SEQ=$((SEQ + 1))
  headers="$TMP/headers"
  read -r status time < <(curl -4 -A "$UA" -s -o /dev/null -D "$headers" -m 120 \
    -w "%{http_code} %{time_total}\n" -X POST --data-binary @"$TMP/$body" \
    -H "X-Debug-ID: $RUN/$label-$SEQ-g$gap" \
    "https://$host/submit/telemetry/$(uuidgen)/edge-test/Firefox/77.0a1/default/20200415104457?v=4" \
    || echo "000 0")
  # CDN node that served the request, if any, to correlate with CDN logs
  served_by=$(grep -i '^x-served-by:' "$headers" 2>/dev/null | cut -d' ' -f2 | tr -d '\r' || true)
  printf '%s,%s,%s,%s,%s,%s,%s,%s\n' "$(date -u +%FT%TZ)" "$label" "$gap" "$body" \
    "$status" "$time" "$served_by" "$label-$SEQ-g$gap" >>"$OUT"
  if [[ "$status" != 200 ]]; then
    printf '%s  %-6s %s after %ss idle (%s body, %s)\n' "$(date -u +%T)" "$label" "$status" \
      "$gap" "$body" "${served_by:-no served-by}"
  fi
}

echo "time,path,gap_seconds,body,status,time_total,served_by,request" >"$OUT"
echo "RUN=$RUN HOST=$HOST${DIRECT_HOST:+ DIRECT_HOST=$DIRECT_HOST} for ${DURATION}s, writing $OUT"
echo "Non-200 responses:"

end=$((SECONDS + DURATION))
gap=0
while ((SECONDS < end)); do
  send main "$HOST" "$gap"
  if [[ -n "$DIRECT_HOST" ]]; then send direct "$DIRECT_HOST" "$gap"; fi
  next_gap
  gap="$GAP"
  ((SECONDS + gap < end)) || break
  sleep "$gap"
done

echo
echo "Summary (path, status, count):"
tail -n +2 "$OUT" | cut -d, -f2,5 | sort | uniq -c | awk '{print "  " $2 " " $1}' | tr ',' ' '
echo "Requests by idle time before them (status 200 / total):"
awk -F, 'NR > 1 {b = ($3 >= 600 ? ">= 600s" : ($3 >= 300 ? "300-599s" : "< 300s")); n[b]++; if ($5 == 200) ok[b]++}
  END {for (b in n) printf "  %-9s %d / %d\n", b, ok[b], n[b]}' "$OUT" | sort
echo "Non-200 by gap: errors after long gaps point at idle connection reuse."
awk -F, 'NR > 1 && $5 != 200 {print "  " $8 " " $5 " gap=" $3 "s body=" $4 " " $7}' "$OUT"
echo "Check for lost and duplicated requests with soak.sql (RUN=$RUN)."
