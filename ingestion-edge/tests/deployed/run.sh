#!/usr/bin/env bash
# Checks against a deployed edge. See docs/ingestion-edge/testing-deployed.md.
#
# Usage: run.sh [-H host] [-D direct_host] [-T tls_reference_host] [-r run] [-n repeat] [-6]
#   -H  host to test (default: incoming.telemetry.allizom.org)
#   -D  optional host that bypasses the CDN (the origin load balancer); also
#       checks that client IP headers sent to it directly are dropped
#   -T  optional host to compare TLS versions and ciphers with
#   -r  run id used in X-Debug-ID (default: edge-<UTC timestamp>)
#   -n  requests per check (default: 3)
#   -6  use IPv6 instead of IPv4
#
# Status codes are checked here. Header and geo handling is checked afterwards
# with verify.sql, using the printed run id. All requests use the User-Agent
# edge-test/<run>, to find them in CDN logs (see cdn-logs.sql).
set -euo pipefail

HOST="incoming.telemetry.allizom.org"
DIRECT_HOST=""
TLS_REFERENCE=""
RUN="edge-$(date -u +%Y%m%d-%H%M)"
REPEAT=3
IP="-4"
while getopts "H:D:T:r:n:6" opt; do
  case "$opt" in
    H) HOST="$OPTARG" ;;
    D) DIRECT_HOST="$OPTARG" ;;
    T) TLS_REFERENCE="$OPTARG" ;;
    r) RUN="$OPTARG" ;;
    n) REPEAT="$OPTARG" ;;
    6) IP="-6" ;;
    *) sed -n '2,12p' "$0"; exit 2 ;;
  esac
done

SPOOF_IP="203.0.113.99"   # documentation range; must never show up in results
CLIENT_XFF="198.51.100.7" # documentation range
MAX_BODY=1048576          # accepted: nginx default client_max_body_size 1m (1 MiB)
OVER_LIMIT=1100000        # rejected with 413
UA="edge-test/$RUN"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
FAILURES=0
SENT=0 # HTTP requests sent, to compare with CDN log rows

submit_path() {
  # invalid doctype: lands in payload_bytes_error, not in live tables
  echo "/submit/telemetry/$(uuidgen)/edge-test/Firefox/77.0a1/default/20200415104457?v=4"
}

# check <name> <expected status> <curl args...>; repeats and reports any mismatch
check() {
  local name="$1" expected="$2" codes=() code
  shift 2
  for _ in $(seq 1 "$REPEAT"); do
    SENT=$((SENT + 1))
    code=$(curl "$IP" -A "$UA" -s -o /dev/null -w "%{http_code}" -m 120 "$@" || echo "000")
    codes+=("$code")
  done
  if printf '%s\n' "${codes[@]}" | grep -qv "^${expected}$"; then
    FAILURES=$((FAILURES + 1))
    printf 'FAIL  %-36s expected %s, got %s\n' "$name" "$expected" "${codes[*]}"
  else
    printf 'ok    %-36s %s\n' "$name" "$expected"
  fi
}

# tagged requests checked later with verify.sql
path_checks() {
  local label="$1" host="$2" scheme
  for scheme in https http; do
    check "$label/$scheme-baseline" 200 -X POST -d '{}' \
      -H "X-Debug-ID: $RUN/$label-$scheme-baseline" "$scheme://$host$(submit_path)"
  done
  check "$label/client-xff" 200 -X POST -d '{}' -H "X-Forwarded-For: $CLIENT_XFF" \
    -H "X-Debug-ID: $RUN/$label-client-xff" "https://$host$(submit_path)"
  check "$label/spoofed-client-ip" 200 -X POST -d '{}' -H "X-Ingestion-Client-IP: $SPOOF_IP" \
    -H "X-Debug-ID: $RUN/$label-spoofed-client-ip" "https://$host$(submit_path)"
}

echo "RUN=$RUN HOST=$HOST${DIRECT_HOST:+ DIRECT_HOST=$DIRECT_HOST}"
SENT=$((SENT + 1))
echo "version: $(curl "$IP" -A "$UA" -s -m 10 "https://$HOST/__version__")"
echo

echo "== Request path (verify with verify.sql)"
path_checks main "$HOST"
if [[ -n "$DIRECT_HOST" ]]; then
  path_checks direct "$DIRECT_HOST"
  echo "== Client IP headers sent directly to the origin (verify with verify.sql)"
  # Only the CDN may set these. Sent directly, they must be dropped, so geo is
  # still the tester's and the spoofed IP is never used.
  D="$DIRECT_HOST"
  check direct/spoofed-client-ip-http 200 -X POST -d '{}' -H "X-Ingestion-Client-IP: $SPOOF_IP" \
    -H "X-Debug-ID: $RUN/direct-spoofed-client-ip-http" "http://$D$(submit_path)"
  check direct/spoofed-client-ip-tls 200 -X POST -d '{}' -H "X-Ingestion-Client-IP: $SPOOF_IP" \
    -H "X-Ingestion-Client-TLS: spoofed" \
    -H "X-Debug-ID: $RUN/direct-spoofed-client-ip-tls" "https://$D$(submit_path)"
  check direct/spoofed-wrong-token 200 -X POST -d '{}' -H "X-Ingestion-Client-IP: $SPOOF_IP" \
    -H "X-Fastly-Request: not-the-token" \
    -H "X-Debug-ID: $RUN/direct-spoofed-wrong-token" "https://$D$(submit_path)"
fi

echo "== Routes and methods"
U="https://$HOST"
check post 200 -X POST -d '{}' -H "X-Debug-ID: $RUN/post" "$U$(submit_path)"
check put 200 -X PUT -d '{}' -H "X-Debug-ID: $RUN/put" "$U$(submit_path)"
check get-stub 200 -H "X-Debug-ID: $RUN/get-stub" "$U/stub/v8/1/$RUN"
check cors-preflight 204 -X OPTIONS -H "Origin: https://example.com" \
  -H "Access-Control-Request-Method: POST" "$U$(submit_path)"
check get-submit 405 -X GET "$U$(submit_path)"
check unknown-route 404 -X POST -d '{}' "$U/edge-test-unknown-route"

echo "== HTTP versions"
check http1.0 200 --http1.0 -X POST -d '{}' -H "X-Debug-ID: $RUN/http1.0" "$U$(submit_path)"
check http2 200 --http2 -X POST -d '{}' -H "X-Debug-ID: $RUN/http2" "$U$(submit_path)"

echo "== Bodies"
printf '{"test": "%s"}' "$RUN" | gzip >"$TMP/body.gz"
check gzip 200 -X POST --data-binary @"$TMP/body.gz" -H "Content-Encoding: gzip" \
  -H "X-Debug-ID: $RUN/gzip" "$U$(submit_path)"
check chunked 200 -X POST -d '{}' -H "Transfer-Encoding: chunked" \
  -H "X-Debug-ID: $RUN/chunked" "$U$(submit_path)"
check expect-100-continue 200 -X POST -d '{}' -H "Expect: 100-continue" \
  -H "X-Debug-ID: $RUN/expect" "$U$(submit_path)"
head -c "$MAX_BODY" /dev/urandom >"$TMP/max"
head -c "$OVER_LIMIT" /dev/urandom >"$TMP/over"
check size-max 200 -X POST --data-binary @"$TMP/max" -H "X-Debug-ID: $RUN/size-max" "$U$(submit_path)"
check size-over-limit 413 -X POST --data-binary @"$TMP/over" "$U$(submit_path)"
head -c 200000 /dev/urandom >"$TMP/slow"
check slow-upload 200 -X POST --data-binary @"$TMP/slow" --limit-rate 5k \
  -H "X-Debug-ID: $RUN/slow-upload" "$U$(submit_path)"

echo "== Caching"
cached=0
for _ in 1 2 3; do
  SENT=$((SENT + 1))
  if curl "$IP" -A "$UA" -s -D - -o /dev/null -m 10 "$U/stub/v8/1/$RUN-cache" | grep -qi '^x-cache: .*hit'; then
    cached=1
  fi
done
if ((cached)); then
  FAILURES=$((FAILURES + 1)); echo "FAIL  repeated GET served from cache"
else
  echo "ok    repeated GET not cached"
fi

echo "== Parallel requests"
SENT=$((SENT + 50))
burst_codes=$(seq 1 50 | xargs -P 25 -I{} curl "$IP" -A "$UA" -s -o /dev/null -w "%{http_code}\n" -m 120 \
  -X POST -d '{}' -H "X-Debug-ID: $RUN/burst" \
  "$U/submit/telemetry/$RUN-{}/edge-test/Firefox/77.0a1/default/20200415104457?v=4" || true)
burst_failed=$(grep -vc '^200$' <<<"$burst_codes" || true)
if ((burst_failed)); then
  FAILURES=$((FAILURES + 1))
  echo "FAIL  burst: $burst_failed of 50 parallel requests not 200: $(sort <<<"$burst_codes" | uniq -c | tr -s ' ' | tr '\n' ' ')"
else
  echo "ok    burst: 50 parallel requests"
fi

echo "== Latency (median of 10 small requests, seconds)"
for h in "$HOST" ${DIRECT_HOST:+"$DIRECT_HOST"}; do
  times=()
  for _ in $(seq 1 10); do
    SENT=$((SENT + 1))
    times+=("$(curl "$IP" -A "$UA" -s -o /dev/null -w "%{time_total}" -m 30 -X POST -d '{}' \
      -H "X-Debug-ID: $RUN/latency" "https://$h$(submit_path)" || echo "30")")
  done
  echo "      $h $(printf '%s\n' "${times[@]}" | sort -n | sed -n '5p')"
done

if [[ -n "$TLS_REFERENCE" ]]; then
  echo "== TLS (protocol cipher combos offered by one host only)"
  # prints "New, <protocol>, Cipher is <cipher>" for a handshake
  negotiated() {
    openssl s_client -connect "$1:443" -servername "$1" "${@:2}" </dev/null 2>/dev/null |
      grep -m 1 "^New, " || true
  }
  ciphers=$(openssl ciphers 'ALL:@SECLEVEL=0' | tr ':' '\n' | grep -v '^TLS_')
  suites=$(openssl ciphers -s -tls1_3 | tr ':' '\n')
  for h in "$HOST" "$TLS_REFERENCE"; do
    {
      for p in tls1 tls1_1 tls1_2; do
        for c in $ciphers; do
          if negotiated "$h" "-$p" -cipher "$c:@SECLEVEL=0" | grep -q "^New, TLS"; then
            echo "$p $c"
          fi
        done
      done
      for c in $suites; do
        if negotiated "$h" -tls1_3 -ciphersuites "$c" | grep -q "^New, TLS"; then
          echo "tls1_3 $c"
        fi
      done
    } | sort >"$TMP/tls-$h"
  done
  echo "only on $HOST:";          comm -23 "$TMP/tls-$HOST" "$TMP/tls-$TLS_REFERENCE"
  echo "only on $TLS_REFERENCE:"; comm -13 "$TMP/tls-$HOST" "$TMP/tls-$TLS_REFERENCE"

  # clients without AES hardware often prefer ChaCha20; they need a fallback
  echo "== TLS 1.2 client preferring ChaCha20, then AES-GCM"
  for h in "$HOST" "$TLS_REFERENCE"; do
    printf '      %-40s %s\n' "$h" "$(negotiated "$h" -tls1_2 \
      -cipher 'ECDHE-RSA-CHACHA20-POLY1305:ECDHE-RSA-AES128-GCM-SHA256:ECDHE-RSA-AES128-SHA')"
  done

  # older clients only trust older roots, so the chain should match
  echo "== Certificate chain (subject <- issuer)"
  for h in "$HOST" "$TLS_REFERENCE"; do
    echo "      $h"
    openssl s_client -connect "$h:443" -servername "$h" -showcerts </dev/null 2>/dev/null |
      awk '/^ *[0-9]+ s:/ {sub(/^ *[0-9]+ s:/, ""); s = $0} /^ *i:/ {sub(/^ *i:/, ""); print "        " s " <- " $0}'
  done
fi

echo
echo "RUN=$RUN, $FAILURES failed checks, $SENT requests sent."
echo "Verify request handling with verify.sql and CDN logs with cdn-logs.sql."
exit $((FAILURES > 0))
