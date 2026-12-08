#!/usr/bin/env bash
#
# build-bundle.sh -- produce the offline demo bundle of the Spark Connect propagation PoC.
#
# Runs on a build host WITH internet and the usual toolchain (docker, git, JDK 21 + maven,
# python3; node/npm only for --decks). It:
#   1. builds the plugin jar, the AuthZEN Polaris fork, and every image compose.yaml builds
#      (spark, polaris-console, sparql-console, ontop, and the `tools` client)
#   2. pulls every upstream image compose.yaml names
#   3. writes compose.offline.yaml: an override that strips every `build:`, forbids pulling,
#      and points digest-pinned images at a plain tag (see retag below)
#   4. assembles the bundle: compose files, the files compose bind-mounts, the scripts and docs;
#      when there are slide decks, they ship as the `slides` nginx container on :3003
#   5. `docker save`s every image into one gzipped tarball (shared layers are stored once)
#   6. tars the lot into dist/offline/spark-connect-poc-offline-<date>.tar.gz
#
# The demo machine then needs docker and Docker Compose >= 2.24 and nothing else -- no JDK, no
# python, no network. See offline/README.md, which ships as the bundle's README.
#
# Flags:
#   --output DIR    output root (default: dist/offline)
#   --skip-build    don't build anything; save whatever is tagged now (still pulls upstream images
#                   that are missing). Careful: an image last built on another branch is packed
#                   as it is, and the bundle then runs that branch's code
#   --decks         build the slide decks (docs/presentations/build.sh, needs npm) first; without
#                   it, decks already in docs/build/presentations are shipped if there are any
#   --no-decks      ship no slides even if docs/build/presentations exists
#   --no-tar        leave the assembled bundle directory, skip the final tarball
#   -h, --help      show this help
#
# Saved images are for this host's architecture. Build on amd64 for an amd64 demo machine.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

BUNDLE_NAME="spark-connect-poc-offline"
OUT_ROOT="dist/offline"
SKIP_BUILD=0
BUILD_DECKS=0
SHIP_DECKS=1
DO_TAR=1
while [[ $# -gt 0 ]]; do
  case "$1" in
    --output)     OUT_ROOT="${2:?--output needs a directory argument}"; shift 2 ;;
    --skip-build) SKIP_BUILD=1; shift ;;
    --decks)      BUILD_DECKS=1; shift ;;
    --no-decks)   SHIP_DECKS=0; shift ;;
    --no-tar)     DO_TAR=0; shift ;;
    -h|--help)    sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown flag: $1 (try --help)" >&2; exit 2 ;;
  esac
done

need() { command -v "$1" >/dev/null 2>&1 || { echo "✗ '$1' not found on PATH" >&2; exit 1; }; }
need docker
need git
need python3
docker compose version >/dev/null 2>&1 || { echo "✗ docker compose v2 not found" >&2; exit 1; }

if [[ $SHIP_DECKS -eq 1 && $BUILD_DECKS -eq 1 ]]; then
  need npm
  echo "▶ [0/6] Slide decks"
  docs/presentations/build.sh
fi
# A deck is a folder of docs/build/presentations with an index.html in it.
if [[ $SHIP_DECKS -eq 1 ]] && compgen -G "docs/build/presentations/*/index.html" >/dev/null; then
  PROFILES="tools,slides"
else
  SHIP_DECKS=0
  PROFILES="tools"
fi

# Every compose call here sees the `tools` profile, so the client image is built and saved, and
# `slides` when there are decks to serve.
COMPOSE=(env COMPOSE_PROFILES="$PROFILES" docker compose)

STAGE="$OUT_ROOT/$BUNDLE_NAME"
IMAGES_DIR="$STAGE/images"
DATE="$(date +%Y%m%d)"
TARBALL="$OUT_ROOT/$BUNDLE_NAME-$DATE.tar.gz"
ARCH="$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}')"

echo "▶ Output:    $STAGE"
echo "▶ Platform:  $ARCH (saved images only run there)"
echo

# --- 1. build -----------------------------------------------------------------------------------
if [[ $SKIP_BUILD -eq 0 ]]; then
  need mvn
  echo "▶ [1/6] Plugin jar"
  make jar
  echo "▶ [1/6] Polaris AuthZEN fork (Gradle in a JDK 21 container; slow the first time)"
  make polaris-image
  echo "▶ [1/6] Images compose.yaml builds"
  "${COMPOSE[@]}" build
else
  echo "▶ [1/6] --skip-build: using the images tagged now"
  echo "  ! they are packed as they are: one built on another branch runs that branch's code"
fi

# --- 2. upstream images -------------------------------------------------------------------------
# One JSON read of the resolved config gives every service's image, whether compose builds it,
# and its bind mounts. Upstream = neither built by compose nor one of ours (the Polaris fork is
# ours but built outside compose, by `make polaris-image`).
CONFIG_JSON="$(mktemp)"
trap 'rm -f "$CONFIG_JSON"' EXIT
"${COMPOSE[@]}" config --format json > "$CONFIG_JSON"

mapfile -t UPSTREAM < <(python3 -I - "$CONFIG_JSON" <<'EOF'
import json, sys
cfg = json.load(open(sys.argv[1]))
seen = set()
for svc in cfg["services"].values():
    img = svc.get("image", "")
    if img and "build" not in svc and not img.startswith("spark-connect-propagation/") and img not in seen:
        seen.add(img)
        print(img)
EOF
)
echo "▶ [2/6] Pulling ${#UPSTREAM[@]} upstream image(s)"
for img in "${UPSTREAM[@]}"; do
  if [[ $SKIP_BUILD -eq 1 ]] && docker image inspect "$img" >/dev/null 2>&1; then
    echo "  • $img (present)"
  else
    echo "  • $img"
    docker pull -q "$img" >/dev/null
  fi
done

# --- 3. compose.offline.yaml --------------------------------------------------------------------
# `docker load` restores tags but not repository digests, so an `image: repo:tag@sha256:...` that
# was found a moment ago by digest is "No such image" on the demo machine. Each digest-pinned image
# is retagged here as repo:offline-<digest prefix>, which still names exactly that image, and the
# override points the service at the new tag.
echo "▶ [3/6] Writing compose.offline.yaml"
rm -rf "$STAGE"
mkdir -p "$IMAGES_DIR"
cp compose.yaml "$STAGE/compose.yaml"

mapfile -t RETAGS < <(python3 -I - "$CONFIG_JSON" <<'EOF'
import json, sys
cfg = json.load(open(sys.argv[1]))
seen = set()
for svc in cfg["services"].values():
    img = svc.get("image", "")
    if "@sha256:" in img and img not in seen:
        seen.add(img)
        name, digest = img.split("@sha256:")
        # Drop a tag, if there is one: a colon after the last slash (one before it is a port).
        path, _, last = name.rpartition("/")
        repo = f"{path}/{last.split(':')[0]}" if path else last.split(":")[0]
        print(f"{img} {repo}:offline-{digest[:12]}")
EOF
)
for pair in "${RETAGS[@]}"; do
  read -r from to <<<"$pair"
  docker tag "$from" "$to"
  echo "  • $from → $to"
done

python3 -I - "$CONFIG_JSON" "$STAGE/compose.offline.yaml" "${RETAGS[@]}" <<'EOF'
import json, sys
cfg = json.load(open(sys.argv[1]))
out = sys.argv[2]
retag = dict(pair.split(" ", 1) for pair in sys.argv[3:])
lines = [
    "# Generated by offline/build-bundle.sh -- the offline overlay on compose.yaml.",
    "#",
    "# Every image is already loaded (install.sh does it), so nothing may be built or pulled: a",
    "# missing image fails at once instead of hanging on a network that is not there.",
    "# Digest-pinned images point at the tag the bundle retagged them to, because `docker load`",
    "# does not restore repository digests. Needs Docker Compose >= 2.24 for !reset.",
    "services:",
]
for name in sorted(cfg["services"]):
    svc = cfg["services"][name]
    lines.append(f"  {name}:")
    if "build" in svc:
        lines.append("    build: !reset null")
    img = svc.get("image", "")
    if img in retag:
        lines.append(f"    image: {retag[img]}")
    lines.append("    pull_policy: never")
open(out, "w").write("\n".join(lines) + "\n")
EOF

# The final image list, as the demo machine will resolve it.
mapfile -t IMAGES < <(cd "$STAGE" \
  && COMPOSE_FILE=compose.yaml:compose.offline.yaml COMPOSE_PROFILES="$PROFILES" docker compose config --images \
  | sort -u)
for img in "${IMAGES[@]}"; do
  docker image inspect "$img" >/dev/null 2>&1 || { echo "✗ missing image: $img" >&2; exit 1; }
done

# --- 4. assemble --------------------------------------------------------------------------------
echo "▶ [4/6] Assembling the bundle"

# Whatever compose bind-mounts from the repository (realm, policy setup, bootstrap, audit sink,
# client sources, demo, tests), copied at the same relative paths so compose.yaml works unchanged.
# Only tracked files: no .venv, no build output.
mapfile -t BIND_SOURCES < <(python3 -I - "$CONFIG_JSON" "$REPO_ROOT" <<'EOF'
import json, os, sys
cfg, root = json.load(open(sys.argv[1])), sys.argv[2]
seen = set()
for svc in cfg["services"].values():
    for vol in svc.get("volumes", []):
        src = vol.get("source", "")
        if vol.get("type") == "bind" and src.startswith(root + os.sep):
            rel = os.path.relpath(src, root)
            if rel not in seen:
                seen.add(rel)
                print(rel)
EOF
)
git ls-files -z -- "${BIND_SOURCES[@]}" | tar -C "$REPO_ROOT" --null -T - -cf - | tar -C "$STAGE" -xf -
echo "  • bind-mounted sources: ${BIND_SOURCES[*]}"

cp offline/README.md offline/install.sh offline/uninstall.sh offline/demo.sh "$STAGE/"
chmod +x "$STAGE/install.sh" "$STAGE/uninstall.sh" "$STAGE/demo.sh"

# Plain `docker compose ...` in the bundle directory picks up both files from here.
cat > "$STAGE/.env" <<'EOF'
# Read by docker compose in this directory, so `docker compose ps`, `logs` etc. see the offline
# overlay without -f flags.
COMPOSE_FILE=compose.yaml:compose.offline.yaml
COMPOSE_PATH_SEPARATOR=:
# Spark Connect's channel-level pre-shared key (not the user's token). Server and client agree on
# it through compose.yaml's default; change it here to change both.
CONNECT_SHARED_SECRET=poc-shared-secret
EOF
if [[ $SHIP_DECKS -eq 1 ]]; then
  cat >> "$STAGE/.env" <<'EOF'
# Starts the slides container (the decks, on http://localhost:3003) with the rest of the stack.
COMPOSE_PROFILES=slides
EOF
fi

# The PoC's own documentation, for reading on the demo machine.
mkdir -p "$STAGE/docs"
cp README.md AUTHZEN-SUMMARY.md FINDINGS.md "$STAGE/docs/"
git ls-files -z -- docs/authzen-pdp.md docs/*.png | xargs -0 -I{} cp {} "$STAGE/docs/"

if [[ $SHIP_DECKS -eq 1 ]]; then
  echo "  • slide decks, in the slides image: $(cd docs/build/presentations && ls -d */index.html | sed 's#/index.html##' | tr '\n' ' ')"
else
  echo "  • no slide decks (none in docs/build/presentations, or --no-decks; --decks builds them)"
fi

# --- 5. save images -----------------------------------------------------------------------------
echo "▶ [5/6] Saving ${#IMAGES[@]} images (the slow part)"
printf '  • %s\n' "${IMAGES[@]}"
docker save "${IMAGES[@]}" | gzip -1 > "$IMAGES_DIR/images.tar.gz"

{
  echo "Spark Connect propagation PoC -- offline bundle"
  echo "built:    $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "commit:   $(git rev-parse --short HEAD)$(git diff --quiet HEAD -- . ':!docs/presentations' || echo ' (dirty)')"
  echo "branch:   $(git rev-parse --abbrev-ref HEAD)"
  echo "platform: $ARCH"
  echo
  printf '%-90s %s\n' "image" "id"
  for img in "${IMAGES[@]}"; do
    printf '%-90s %s\n' "$img" "$(docker image inspect "$img" --format '{{.Id}}')"
  done
} > "$IMAGES_DIR/MANIFEST.txt"

echo
du -sh "$IMAGES_DIR/images.tar.gz" | sed 's/^/  /'
du -sh "$STAGE" | sed 's/^/  total  /'

# --- 6. tar -------------------------------------------------------------------------------------
if [[ $DO_TAR -eq 1 ]]; then
  echo "▶ [6/6] Creating $TARBALL"
  # The images are gzipped already; a second gzip pass over them would only cost time.
  tar -C "$OUT_ROOT" -cf "${TARBALL%.gz}" "$BUNDLE_NAME"
  rm -f "$TARBALL"
  gzip -1 "${TARBALL%.gz}"
  echo "✓ $(du -sh "$TARBALL" | cut -f1)  $TARBALL"
  cat <<EOF

On the demo machine (docker + Docker Compose >= 2.24, nothing else):
  tar xzf ${TARBALL##*/}
  cd $BUNDLE_NAME
  ./install.sh            # loads images, checks /etc/hosts, starts the stack, seeds tables
  ./demo.sh               # lists the walkthroughs
EOF
else
  cat <<EOF

✓ Bundle staged at $STAGE (--no-tar). Try it in place with:
  cd $STAGE && ./install.sh
EOF
fi
