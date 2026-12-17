#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: scripts/ci-local.sh [--signoff] [--force]

Runs the same checks as the GitHub Actions workflow, stopping at the first
failure: dependency sync (frozen lockfile), ruff lint, ruff format check, mypy,
a Docker image build, and the full pytest suite against throwaway Postgres and
Redis containers on random localhost ports (removed afterwards; your running
stack and its data are never touched). Needs Docker and uv.

A pass on a clean working tree is remembered for that commit, so the pre-push
hook and --signoff never run the checks twice for the same commit.

  --signoff   After the checks pass (or already passed for HEAD), post a
              `local-ci` success status on HEAD via the GitHub CLI. Needs a
              clean tree and HEAD pushed. Usual flow: git push && make ci-signoff
  --force     Run the checks even if this commit already passed.
  --hook      Used by .githooks/pre-push; reads the refs being pushed on stdin.
  -h, --help  Show this help
EOF
}

SIGNOFF=0 FORCE=0 HOOK=0
while [ $# -gt 0 ]; do
  case "$1" in
    --signoff) SIGNOFF=1 ;;
    --force) FORCE=1 ;;
    --hook) HOOK=1 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
  shift
done

# Git exports GIT_DIR and friends to hooks; keep them away from the tools we run.
unset $(git rev-parse --local-env-vars)

ROOT="$(git rev-parse --show-toplevel)"
cd "$ROOT"
PASSED_DIR="$(git rev-parse --path-format=absolute --git-common-dir)/local-ci-passed"
LOG_DIR="$(mktemp -d "${TMPDIR:-/tmp}/ci-local.XXXXXX")"
IMAGE_TAG="bulk-action-platform:ci-local"

die() { echo "ci-local: $*" >&2; exit 1; }
tree_is_clean() { [ -z "$(git status --porcelain)" ]; }
head_sha() { git rev-parse HEAD; }
already_passed() { [ "$FORCE" = 0 ] && [ -f "$PASSED_DIR/$1" ]; }

step() {
  local label="$1" log="$LOG_DIR/$(printf '%s' "$1" | tr -c 'A-Za-z0-9' '_').log" start="$SECONDS"
  shift
  printf '==> %s\n' "$label"
  if "$@" >"$log" 2>&1; then
    printf '    ok (%ss)\n' "$((SECONDS - start))"
  else
    printf '    FAILED (%ss). Last lines of %s:\n' "$((SECONDS - start))" "$log"
    tail -n 40 "$log" | sed 's/^/      /'
    exit 1
  fi
}

CONTAINERS=()
remove_containers() {
  if [ "${#CONTAINERS[@]}" -gt 0 ]; then
    docker rm -f "${CONTAINERS[@]}" >/dev/null 2>&1 || true
  fi
}
host_port() { docker port "$1" "$2/tcp" | head -n 1 | sed 's/.*://'; }

start_services() {
  trap remove_containers EXIT
  echo "==> throwaway Postgres and Redis"
  local pg redis tries=0
  pg="$(docker run -d --rm -e POSTGRES_USER=bulk -e POSTGRES_PASSWORD=bulk -e POSTGRES_DB=bulk \
    -p 127.0.0.1::5432 postgres:16-alpine)"
  CONTAINERS+=("$pg")
  redis="$(docker run -d --rm -p 127.0.0.1::6379 redis:7-alpine)"
  CONTAINERS+=("$redis")
  PG_PORT="$(host_port "$pg" 5432)"
  REDIS_PORT="$(host_port "$redis" 6379)"
  # pg_isready inside the container: no local psql needed. The init script
  # restarts the server once, so require two consecutive successes.
  until docker exec "$pg" pg_isready -U bulk -d bulk -q && sleep 1 \
      && docker exec "$pg" pg_isready -U bulk -d bulk -q; do
    tries=$((tries + 1))
    [ "$tries" -lt 60 ] || die "the Postgres container did not become ready."
    sleep 1
  done
}

run_checks() {
  docker info >/dev/null 2>&1 || die "Docker must be running: tests use throwaway containers."
  command -v uv >/dev/null 2>&1 || die "uv is not installed (https://docs.astral.sh/uv/)."

  step "uv sync --frozen" uv sync --frozen
  step "ruff check" uv run ruff check .
  step "ruff format --check" uv run ruff format --check .
  step "mypy" uv run mypy
  step "docker build" docker build -q -t "$IMAGE_TAG" .

  start_services
  step "pytest (Postgres :$PG_PORT, Redis :$REDIS_PORT)" env \
    TEST_ADMIN_DATABASE_URL="postgresql://bulk:bulk@127.0.0.1:$PG_PORT/bulk" \
    TEST_REDIS_URL="redis://127.0.0.1:$REDIS_PORT/15" \
    uv run pytest -q
}

check_head() {
  local sha clean=0
  sha="$(head_sha)"
  if already_passed "$sha"; then
    echo "ci-local: $sha already passed; not running the checks again (--force to rerun)."
    return
  fi
  if tree_is_clean; then clean=1; fi
  run_checks
  if [ "$clean" = 1 ] && [ "$(head_sha)" = "$sha" ] && tree_is_clean; then
    mkdir -p "$PASSED_DIR"
    touch "$PASSED_DIR/$sha"
    echo "ci-local: passed for $sha."
  else
    echo "ci-local: passed, but on uncommitted changes, so this is not recorded for a sign-off."
  fi
}

if [ "$HOOK" = 1 ]; then
  zero="0000000000000000000000000000000000000000"
  checked=0
  while read -r local_ref local_sha remote_ref _remote_sha; do
    [ -n "${local_sha:-}" ] && [ "$local_sha" != "$zero" ] || continue
    if [ "$remote_ref" = "refs/heads/main" ]; then
      die "pushing to main is not allowed; open a pull request (see CONTRIBUTING.md)."
    fi
    if [ "$local_sha" = "$(head_sha)" ]; then
      [ "$checked" = 1 ] || check_head
      checked=1
    elif ! already_passed "$local_sha"; then
      echo "ci-local: $local_ref is not checked out here, so it was not checked."
    fi
  done
  [ "$checked" = 0 ] || echo "ci-local: after the push, run 'make ci-signoff' to mark the pull request."
  exit 0
fi

if [ "$SIGNOFF" = 1 ]; then
  tree_is_clean || die "commit or stash your changes first: the sign-off is for the exact commit."
  command -v gh >/dev/null 2>&1 || die "the GitHub CLI (gh) is needed to post the sign-off."
  sha="$(head_sha)"
  repo="$(gh repo view --json nameWithOwner -q .nameWithOwner)"
  gh api "repos/$repo/commits/$sha" --silent 2>/dev/null \
    || die "$sha is not on GitHub yet. Push it, then run this again (the checks will not rerun)."
  check_head
  [ "$(head_sha)" = "$sha" ] && [ -f "$PASSED_DIR/$sha" ] \
    || die "HEAD or the working tree changed during the checks; nothing was signed off."
  gh api -X POST "repos/$repo/statuses/$sha" -f state=success -f context=local-ci \
    -f description="scripts/ci-local.sh passed" --silent
  echo "ci-local: signed off $sha as local-ci."
  exit 0
fi

check_head
