#!/usr/bin/env bash
#
# demo.sh -- run the PoC's walkthroughs and checks, each in the client container.
#
# The offline counterpart of the repository's `make demo`, `make demo-sparql`, `make test` and
# friends. Nothing runs on the host but docker: the client image carries Python, pyspark-client and
# pytest, and the client package, demos and tests are mounted from this directory.
#
#   ./demo.sh walkthrough     alice and bob sign in with the device flow, run the same queries,
#                             and get different answers (needs the /etc/hosts aliases: you open
#                             the sign-in URL in a browser)
#   ./demo.sh jvm             the same walkthrough, driven by the JVM client
#   ./demo.sh rust            ...and by the Rust client
#   ./demo.sh sparql          the same two users asking the same questions in SPARQL, via Ontop
#   ./demo.sh smoke           one quick end-to-end query as alice
#   ./demo.sh seed            (re)create the demo tables as alice
#   ./demo.sh test [ARGS]     the end-to-end suite; ARGS go to pytest (e.g. -k authzen)
#   ./demo.sh cid UUID        trace one correlation ID through Spark Connect, Polaris and OpenFGA
#   ./demo.sh policy          reload the OpenFGA policy from docker/openfga/setup.py
#   ./demo.sh status          what is running
#   ./demo.sh logs [SERVICE]  follow logs
#   ./demo.sh urls            where everything is (the slides, if shipped, are on :3003)
set -euo pipefail

cd "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE=(docker compose)

usage() { sed -n '2,/^set -euo/p' "$(basename "${BASH_SOURCE[0]}")" | sed '$d; s/^# \{0,1\}//'; }

# Every walkthrough ends by saying how to trace its correlation ID; here that is ./demo.sh cid.
run() { "${COMPOSE[@]}" run --rm -e "CID_COMMAND=./demo.sh cid " "$@"; }
client() { run client "$@"; }

device_flow_note() {
  cat <<'EOF'
Each user signs in with the device flow: open the URL printed below in a browser on this machine,
and sign in as the user named (the password is the user name). The URL is on keycloak:8080, which
needs the /etc/hosts aliases install.sh offered to add.

Sign bob in from a private window. In alice's window Keycloak would approve the code as alice
without asking, and signing her out first ends the session her token belongs to, so the server
can no longer exchange it and her queries fail with "token exchange rejected ... Invalid token".
EOF
}

cmd="${1:-}"; [ $# -gt 0 ] && shift
case "$cmd" in
  walkthrough|demo|python)
    device_flow_note; client /work/demo/demo.py ;;
  jvm|walkthrough-jvm)
    device_flow_note; run demo-jvm ;;
  rust|walkthrough-rust)
    device_flow_note; run demo-rust ;;
  sparql)       client /work/demo/sparql.py ;;
  smoke)        client /work/tests/smoke.py ;;
  seed)         client /work/tests/scenario.py ;;
  test)         "${COMPOSE[@]}" run --rm --entrypoint python client -m pytest /work/tests -v "$@" ;;
  cid)
    [ -n "${1:-}" ] || { echo "usage: ./demo.sh cid <uuid>" >&2; exit 2; }
    for svc in spark-connect polaris openfga; do
      echo "----- $svc -----"
      "${COMPOSE[@]}" logs --no-log-prefix "$svc" 2>/dev/null | grep -aF "$1" || echo "  (no match)"
    done ;;
  policy)       "${COMPOSE[@]}" run --rm openfga-setup ;;
  status|ps)    "${COMPOSE[@]}" ps -a ;;
  logs)         "${COMPOSE[@]}" logs -f "$@" ;;
  urls)
    cat <<'EOF'
  Polaris console   http://localhost:3000      sign in as alice/alice or bob/bob
  SPARQL console    http://localhost:3002      same users
  Slides            http://localhost:3003      if the bundle has decks
  Marquez lineage   http://localhost:3001
  OpenLineage API   http://localhost:5000/api/v1/lineage
  Ontop SPARQL      http://localhost:8090/sparql
  OpenFGA (AuthZEN) http://localhost:8093
  Keycloak          http://keycloak:8080       admin/admin
  Polaris API       http://polaris:8181
  MinIO console     http://localhost:9001      minio_root/m1n1opwd
  Spark master UI   http://localhost:8082
  Spark worker UI   http://localhost:8081
  Spark driver UI   http://localhost:4040
  Spark Connect     sc://spark-connect:15002
EOF
    ;;
  ""|-h|--help|help) usage ;;
  *) echo "unknown command: $cmd" >&2; usage >&2; exit 2 ;;
esac
