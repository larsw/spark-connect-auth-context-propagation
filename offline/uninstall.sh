#!/usr/bin/env bash
#
# uninstall.sh -- tear the offline demo down.
#
#   ./uninstall.sh                  stop and remove the containers AND the data volumes
#   ./uninstall.sh --keep-data      stop and remove the containers, keep the volumes
#   ./uninstall.sh --images         ...and also remove the images the bundle loaded
#
# The /etc/hosts line install.sh may have added is left alone; it is marked
# "# spark-connect-propagation PoC" and the line after it is the aliases.
set -euo pipefail

cd "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# The profiles .env switches on (slides, when the bundle has decks), plus `tools` for the client
# container. Passed explicitly because a --profile flag would replace .env's COMPOSE_PROFILES.
ENV_PROFILES="$(sed -n 's/^COMPOSE_PROFILES=//p' .env 2>/dev/null | tail -n1 || true)"
ALL=(env COMPOSE_PROFILES="tools${ENV_PROFILES:+,$ENV_PROFILES}" docker compose)

KEEP_DATA=0
REMOVE_IMAGES=0
for arg in "$@"; do
  case "$arg" in
    --keep-data) KEEP_DATA=1 ;;
    --images)    REMOVE_IMAGES=1 ;;
    -h|--help)   sed -n '2,/^set -euo/p' "$(basename "${BASH_SOURCE[0]}")" | sed '$d; s/^# \{0,1\}//'; exit 0 ;;
    # An unknown flag must not fall through to the destructive default.
    *) echo "unknown flag: $arg (try --help)" >&2; exit 2 ;;
  esac
done

# Read the image list before `down`, while compose can still resolve it. A loop, not mapfile,
# which macOS's bash 3.2 does not have.
IMAGES=()
while read -r img; do IMAGES+=("$img"); done < <("${ALL[@]}" config --images | sort -u)

if [ $KEEP_DATA -eq 1 ]; then
  echo "> stopping the stack (keeping data volumes)"
  "${ALL[@]}" down --remove-orphans
else
  echo "> stopping the stack and removing its data volumes"
  "${ALL[@]}" down -v --remove-orphans
fi

if [ $REMOVE_IMAGES -eq 1 ]; then
  echo "> removing ${#IMAGES[@]} images"
  docker rmi "${IMAGES[@]}" || true
fi
echo "done"
