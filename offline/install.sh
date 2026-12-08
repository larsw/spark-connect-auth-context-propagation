#!/usr/bin/env bash
#
# install.sh -- load the PoC's images and bring the stack up, with no network.
#
# Run it on the demo machine, from inside the unpacked bundle. It needs docker and Docker Compose
# >= 2.24 and nothing else: every client, test and setup step runs in a container.
#
#   1. checks docker and compose
#   2. `docker load`s images/images.tar.gz, then checks every image compose needs is present
#   3. checks the /etc/hosts aliases, and offers to add them (prints the sudo command, asks first)
#   4. warns about host ports already in use
#   5. starts the stack and waits for Spark Connect to be healthy
#   6. seeds the demo tables as alice (what the SPARQL endpoint and the walkthroughs read)
#   7. prints the URLs
#
# Flags:
#   --skip-load    the images are loaded already; don't load them again
#   --load-only    load the images and stop
#   --no-seed      don't create the demo tables
#   --yes          add the /etc/hosts aliases without asking (still uses sudo)
#   -h, --help     show this help
#
# Idempotent: safe to re-run.
set -euo pipefail

cd "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

DO_LOAD=1
LOAD_ONLY=0
DO_SEED=1
ASSUME_YES=0
for arg in "$@"; do
  case "$arg" in
    --skip-load) DO_LOAD=0 ;;
    --load-only) LOAD_ONLY=1 ;;
    --no-seed)   DO_SEED=0 ;;
    --yes|-y)    ASSUME_YES=1 ;;
    -h|--help)   sed -n '2,/^set -euo/p' "$(basename "${BASH_SOURCE[0]}")" | sed '$d; s/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown flag: $arg (try --help)" >&2; exit 2 ;;
  esac
done

if [ -t 1 ]; then
  BOLD=$'\033[1m'; RED=$'\033[31m'; GRN=$'\033[32m'; YEL=$'\033[33m'; DIM=$'\033[2m'; RST=$'\033[0m'
else
  BOLD=""; RED=""; GRN=""; YEL=""; DIM=""; RST=""
fi
ok()    { printf '  %s✓%s %s\n' "$GRN" "$RST" "$1"; }
warn()  { printf '  %s!%s %s\n' "$YEL" "$RST" "$1"; }
die()   { printf '  %s✗%s %s\n' "$RED" "$RST" "$1" >&2; exit 1; }
hint()  { printf '    %s%s%s\n' "$DIM" "$1" "$RST"; }
head2() { printf '\n%s%s%s\n' "$BOLD" "$1" "$RST"; }

# --- 1. docker + compose ------------------------------------------------------------------------
head2 "Docker"
command -v docker >/dev/null 2>&1 || die "docker not found"
docker info >/dev/null 2>&1 || die "docker is installed but the daemon is not reachable (is it running? are you in the docker group?)"
ok "docker $(docker version --format '{{.Server.Version}}') ($(docker version --format '{{.Server.Os}}/{{.Server.Arch}}'))"

docker compose version >/dev/null 2>&1 || die "the Docker Compose v2 plugin is not installed ('docker compose')"
COMPOSE_VER="$(docker compose version --short 2>/dev/null | sed 's/^v//; s/[-+].*//')"
# compose.offline.yaml uses `!reset` to drop compose.yaml's build sections, which arrived in 2.24.
if [ "$(printf '%s\n%s\n' "2.24.0" "$COMPOSE_VER" | sort -V | head -n1)" != "2.24.0" ]; then
  die "docker compose $COMPOSE_VER is too old; the bundle needs 2.24 or later"
fi
ok "docker compose $COMPOSE_VER"

# .env sets COMPOSE_FILE, so every plain `docker compose` here uses the offline overlay.
[ -f .env ] && [ -f compose.offline.yaml ] || die "run this from the unpacked bundle (no .env / compose.offline.yaml here)"
COMPOSE=(docker compose)
# The profiles .env switches on (slides, when the bundle has decks), plus `tools` for the client
# container. Passed explicitly because a --profile flag would replace .env's COMPOSE_PROFILES.
ENV_PROFILES="$(sed -n 's/^COMPOSE_PROFILES=//p' .env 2>/dev/null | tail -n1 || true)"
ALL=(env COMPOSE_PROFILES="tools${ENV_PROFILES:+,$ENV_PROFILES}" docker compose)

ARCH_HERE="$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}')"
ARCH_BUNDLE="$(sed -n 's/^platform: *//p' images/MANIFEST.txt 2>/dev/null || true)"
if [ -n "$ARCH_BUNDLE" ] && [ "$ARCH_BUNDLE" != "$ARCH_HERE" ]; then
  warn "the images were built for $ARCH_BUNDLE, and this machine is $ARCH_HERE"
  hint "they may run under emulation very slowly, or not at all; rebuild the bundle on $ARCH_HERE"
fi

# --- 2. images ----------------------------------------------------------------------------------
head2 "Images"
if [ $DO_LOAD -eq 1 ]; then
  [ -f images/images.tar.gz ] || die "images/images.tar.gz is missing -- is this the unpacked bundle?"
  echo "  loading images/images.tar.gz ($(du -h images/images.tar.gz | cut -f1)); this takes a few minutes ..."
  docker load -q -i images/images.tar.gz | sed 's/^/    /'
fi

MISSING=0
while read -r img; do
  if docker image inspect "$img" >/dev/null 2>&1; then
    ok "$img"
  else
    printf '  %s✗%s %s\n' "$RED" "$RST" "$img"; MISSING=$((MISSING+1))
  fi
done < <("${ALL[@]}" config --images | sort -u)
[ $MISSING -eq 0 ] || die "$MISSING image(s) missing; re-run without --skip-load"

if [ $LOAD_ONLY -eq 1 ]; then
  printf '\n  Images loaded (--load-only). Start the stack with %s./install.sh --skip-load%s\n\n' "$BOLD" "$RST"
  exit 0
fi

# --- 3. /etc/hosts ------------------------------------------------------------------------------
# Keycloak stamps one issuer, http://keycloak:8080/realms/spark, into every token, and the browser
# (device flow, both consoles), the containers and the token validators must all reach it at that
# same name. Inside the compose network the service names resolve by themselves; the browser on
# this machine needs them as loopback aliases. Nothing else on the host is touched.
head2 "/etc/hosts aliases (for the browser)"
HOST_ALIASES="keycloak polaris polaris-console minio spark-connect spark-master"
HOSTS_MARKER="# spark-connect-propagation PoC"

resolves() {
  if command -v getent >/dev/null 2>&1; then
    getent hosts "$1" >/dev/null 2>&1
  else
    # macOS has no getent; /etc/hosts is what we would have written to anyway.
    grep -Eq "^[^#]*[[:space:]]$1([[:space:]]|\$)" /etc/hosts 2>/dev/null
  fi
}

MISSING_ALIASES=""
for alias in $HOST_ALIASES; do
  if resolves "$alias"; then ok "$alias resolves"; else warn "$alias does not resolve"; MISSING_ALIASES="$MISSING_ALIASES $alias"; fi
done

if [ -n "$MISSING_ALIASES" ]; then
  HOSTS_CMD="printf '%s\n127.0.0.1 %s\n' '$HOSTS_MARKER' '$HOST_ALIASES' >> /etc/hosts"
  printf '\n  The browser needs them. This appends one line to /etc/hosts, with sudo:\n'
  printf '    %ssudo sh -c \"%s\"%s\n' "$DIM" "$HOSTS_CMD" "$RST"
  reply="n"
  if [ $ASSUME_YES -eq 1 ]; then
    reply="y"
  elif [ -t 0 ]; then
    read -r -p "  Run it now? [y/N] " reply || reply="n"
  fi
  case "$reply" in
    [yY]*) sudo sh -c "$HOSTS_CMD" && ok "added" || warn "failed; run the line above yourself" ;;
    *)     warn "skipped. The stack still starts, and ./demo.sh sparql / test / smoke work without it;"
           hint "the device-flow walkthrough and the consoles need it before you open them in a browser" ;;
  esac
fi

# --- 4. ports -----------------------------------------------------------------------------------
head2 "Host ports"
port_busy() { (exec 3<>"/dev/tcp/127.0.0.1/$1") >/dev/null 2>&1; }
BUSY=0
# Skip the check for ports our own stack already holds (a re-run).
RUNNING="$("${COMPOSE[@]}" ps -q 2>/dev/null | wc -l | tr -d ' ')"
if [ "${RUNNING:-0}" -gt 0 ]; then
  ok "the stack is already running ($RUNNING containers); not checking ports"
else
  for spec in "8080 keycloak" "8181 polaris" "8182 polaris-mgmt" "3000 polaris-console" "9000 minio" \
              "9001 minio-console" "8093 openfga" "15002 spark-connect" "4040 spark-ui" "7077 spark-master" \
              "8082 spark-master-ui" "8081 spark-worker-ui" "3001 marquez-web" "5000 marquez-api" \
              "5001 marquez-admin" "8090 ontop" "3002 sparql-console" "3003 slides"; do
    set -- $spec
    if port_busy "$1"; then warn "port $1 ($2) is in use"; BUSY=$((BUSY+1)); fi
  done
  [ $BUSY -eq 0 ] && ok "all ports free" || hint "stop whatever holds them, or that service will fail to start"
fi

# --- 5. up --------------------------------------------------------------------------------------
head2 "Starting the stack"
"${COMPOSE[@]}" up -d

health() { # service -> healthy | starting | unhealthy | exited | missing
  local id; id="$("${COMPOSE[@]}" ps -aq "$1" 2>/dev/null | head -n1)"
  [ -n "$id" ] || { echo missing; return; }
  docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$id" 2>/dev/null || echo missing
}

printf '  waiting for spark-connect (Keycloak, OpenFGA, Polaris and its bootstrap come first) '
for i in $(seq 1 300); do
  case "$(health spark-connect)" in
    healthy) printf ' %s✓%s\n' "$GRN" "$RST"; break ;;
    unhealthy|exited|dead) printf '\n'; "${COMPOSE[@]}" ps -a; die "spark-connect did not come up; see: docker compose logs spark-connect" ;;
  esac
  # A failed one-shot setup container means spark-connect will never start; say which.
  if [ $((i % 10)) -eq 0 ]; then
    for setup in minio-setup openfga-setup polaris-setup; do
      id="$("${COMPOSE[@]}" ps -aq "$setup" 2>/dev/null | head -n1)"
      [ -n "$id" ] || continue
      code="$(docker inspect --format '{{.State.Status}} {{.State.ExitCode}}' "$id" 2>/dev/null || true)"
      if [ "${code%% *}" = "exited" ] && [ "${code##* }" != "0" ]; then
        printf '\n'; "${COMPOSE[@]}" logs --tail 40 "$setup"; die "$setup failed"
      fi
    done
  fi
  [ "$i" -eq 300 ] && { printf '\n'; "${COMPOSE[@]}" ps -a; die "timed out after 10 minutes"; }
  printf '.'; sleep 2
done

# --- 6. seed ------------------------------------------------------------------------------------
if [ $DO_SEED -eq 1 ]; then
  head2 "Seeding the demo tables (as alice, through Spark Connect)"
  # Bounded: it normally takes well under a minute, and a client that cannot get an answer (a PDP
  # that is not there, say) retries for ever. The container is named so the watchdog can stop it.
  # A watchdog rather than `timeout`, which macOS does not have.
  SEED_NAME="spark-connect-propagation-seed-$$"
  "${COMPOSE[@]}" run --rm -T --name "$SEED_NAME" client /work/tests/scenario.py 2>&1 | sed 's/^/    /' &
  SEED_PID=$!
  # Off our stdout: a sleeping watchdog that still held it would keep `./install.sh | tee` open.
  ( exec >/dev/null 2>&1; sleep 300; docker rm -f "$SEED_NAME" ) &
  WATCHDOG=$!
  if wait "$SEED_PID"; then
    ok "seeded"
  else
    warn "seeding failed or took over 5 minutes; see: docker compose logs spark-connect polaris openfga"
    hint "retry with ./demo.sh seed"
  fi
  kill "$WATCHDOG" 2>/dev/null || true
fi

# --- 7. done ------------------------------------------------------------------------------------
head2 "Ready"
cat <<EOF
  Walkthroughs (each runs in a container; ./demo.sh with no arguments lists them all):
    ${BOLD}./demo.sh walkthrough${RST}   alice and bob, same server, same query, different answers (device flow)
    ${BOLD}./demo.sh jvm${RST} / ${BOLD}rust${RST}    the same walkthrough, driven by the JVM and Rust clients
    ${BOLD}./demo.sh sparql${RST}        the same two users asking in SPARQL, through Ontop
    ${BOLD}./demo.sh test${RST}          the end-to-end suite

  In a browser (sign in as alice/alice or bob/bob):
    Polaris console   http://localhost:3000     ${DIM}(localhost, not the service name)${RST}
    SPARQL console    http://localhost:3002
    Marquez lineage   http://localhost:3001
    Keycloak admin    http://keycloak:8080      ${DIM}(admin/admin)${RST}
    MinIO console     http://localhost:9001     ${DIM}(minio_root/m1n1opwd)${RST}
    Spark master      http://localhost:8082
    Spark driver      http://localhost:4040
EOF
case ",$ENV_PROFILES," in
  *,slides,*) printf '\n  Slides:  %shttp://localhost:3003%s   %s(S in a deck opens the speaker notes)%s\n' "$BOLD" "$RST" "$DIM" "$RST" ;;
esac
printf '\n  Stop: %sdocker compose down%s   Wipe: %s./uninstall.sh%s\n\n' "$BOLD" "$RST" "$BOLD" "$RST"
