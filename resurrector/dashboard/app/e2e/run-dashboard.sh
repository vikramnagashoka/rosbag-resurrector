#!/usr/bin/env bash
# Boot a hermetic dashboard for Playwright. Creates a temp data dir
# with a synthetic bag (the scene demo) pre-indexed, then runs the
# dashboard on port 8967 (or RR_E2E_PORT), separate from the dev instance on
# 8080.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../../../.." && pwd -P)"
CHECKOUT_PKG="${REPO_ROOT}/resurrector"

# The python next to a resurrector command. It has resurrector's dependencies;
# `python` on PATH is often the system one (venvs, Docker layers).
python_next_to() {
  local dir
  dir="$(dirname "$1")"
  if [ -x "${dir}/python" ]; then
    echo "${dir}/python"
  elif [ -x "${dir}/python3" ]; then
    echo "${dir}/python3"
  fi
}

# The resurrector package folder that python $1 imports. Run from / because
# python -c also searches the current folder, which is often the repo root.
package_dir() {
  (cd / && "$1" -c 'import importlib.util as u, os
s = u.find_spec("resurrector")
print(os.path.realpath(os.path.dirname(s.origin)) if s and s.origin else "")') 2>/dev/null || true
}

# Which resurrector to test:
# 1. RESURRECTOR_BIN, an explicit override (e.g. a wheel install), used as is.
# 2. Otherwise the first of PATH's resurrector (an activated venv, or CI's
#    `pip install -e ".[dev]"`) and the dev venv at ~/.venvs/resurrector
#    (CLAUDE.md) that runs this checkout. That skips a released install on
#    PATH, and the dev venv when this is a git worktree: both would test
#    other code while the fixture scripts come from here.
RESURRECTOR_CMD=""
PYTHON_CMD=""
if [ -n "${RESURRECTOR_BIN:-}" ]; then
  if [ ! -f "${RESURRECTOR_BIN}" ] || [ ! -x "${RESURRECTOR_BIN}" ]; then
    echo "RESURRECTOR_BIN=${RESURRECTOR_BIN} is not an executable file." >&2
    exit 1
  fi
  PYTHON_CMD="$(python_next_to "${RESURRECTOR_BIN}")"
  if [ -z "${PYTHON_CMD}" ]; then
    echo "No python next to RESURRECTOR_BIN=${RESURRECTOR_BIN}; the fixture scripts need the one that has its dependencies." >&2
    exit 1
  fi
  RESURRECTOR_CMD="${RESURRECTOR_BIN}"
  pkg="$(package_dir "${PYTHON_CMD}")"
  if [ "${pkg}" != "${CHECKOUT_PKG}" ]; then
    echo "e2e: RESURRECTOR_BIN runs ${pkg:-no resurrector package}, not this checkout (${CHECKOUT_PKG})." >&2
  fi
else
  skipped=""
  seen=""
  for cmd in "$(command -v resurrector || true)" "${HOME}/.venvs/resurrector/bin/resurrector"; do
    if [ -z "${cmd}" ] || [ ! -x "${cmd}" ] || [ "${cmd}" = "${seen}" ]; then
      continue
    fi
    seen="${cmd}"
    py="$(python_next_to "${cmd}")"
    pkg=""
    if [ -n "${py}" ]; then
      pkg="$(package_dir "${py}")"
    fi
    if [ -n "${pkg}" ] && [ "${pkg}" = "${CHECKOUT_PKG}" ]; then
      RESURRECTOR_CMD="${cmd}"
      PYTHON_CMD="${py}"
      break
    elif [ -z "${py}" ]; then
      skipped="${skipped}  ${cmd} has no python next to it"$'\n'
    else
      skipped="${skipped}  ${cmd} runs ${pkg:-no resurrector package}"$'\n'
    fi
  done
  if [ -z "${RESURRECTOR_CMD}" ]; then
    echo "Could not find a resurrector that runs this checkout (${REPO_ROOT})." >&2
    printf '%s' "${skipped}" >&2
    if [ -x "${HOME}/.venvs/resurrector/bin/resurrector" ]; then
      # Reinstalling the dev venv from here would take it from the main checkout.
      echo "Give this checkout a venv of its own and activate it (or set RESURRECTOR_BIN to its bin/resurrector), from the repo root:" >&2
      echo "  python3 -m venv .venv && .venv/bin/pip install -e \".[dev]\" && source .venv/bin/activate" >&2
    else
      echo "Create the dev venv from the repo root:" >&2
      echo "  python3 -m venv ~/.venvs/resurrector && ~/.venvs/resurrector/bin/pip install -e \".[dev]\"" >&2
    fi
    exit 1
  fi
fi
echo "e2e: using ${RESURRECTOR_CMD}" >&2

# A template path, not -t: macOS's mktemp -t ignores TMPDIR.
TMP_BASE="${TMPDIR:-/tmp}"
E2E_ROOT="$(mktemp -d "${TMP_BASE%/}/resurrector-e2e-XXXXXX")"
DASHBOARD_PID=""

# Runs on every exit, including a TERM / INT. Stop the dashboard first: it
# writes into the folder until it exits.
cleanup() {
  if [ -n "${DASHBOARD_PID}" ]; then
    kill -TERM "${DASHBOARD_PID}" 2>/dev/null || true
    wait "${DASHBOARD_PID}" 2>/dev/null || true
  fi
  rm -rf "${E2E_ROOT}"
}
trap cleanup EXIT
# Exiting from the signal traps runs cleanup. INT is forwarded as TERM: a
# background job of a non-interactive shell starts with SIGINT ignored.
trap 'exit 143' TERM
trap 'exit 130' INT

export RESURRECTOR_ALLOWED_ROOTS="${E2E_ROOT}"
# Keep uploaded bags inside the hermetic root (cleaned up on exit, and within
# the allowed roots so post-upload path validation passes).
export RESURRECTOR_UPLOADS_DIR="${E2E_ROOT}/uploads"
# Same for the log of bridges the smoke spec starts through the dashboard.
export RESURRECTOR_BRIDGE_LOG_DIR="${E2E_ROOT}/logs"

# Generate the scene demo bag directly into the hermetic root. Script
# accepts an output path arg so we don't touch the user's $HOME cache.
"${PYTHON_CMD}" "${REPO_ROOT}/tests/fixtures/make_scene_demo_bag.py" \
  "${E2E_ROOT}/scene_demo.mcap"

# A second bag with the SAME topics but a different duration (distinct
# fingerprint so it doesn't dedup) — gives the cross-bag Compare cell two
# runs to overlay.
"${PYTHON_CMD}" "${REPO_ROOT}/tests/fixtures/make_scene_demo_bag.py" \
  "${E2E_ROOT}/scene_run_b.mcap" 6.0

# One that starts at a time JavaScript rounds to an earlier one, for the specs
# to upload.
"${PYTHON_CMD}" "${REPO_ROOT}/tests/fixtures/make_scene_demo_bag.py" \
  "${E2E_ROOT}/odd_start.fixture" 2.0 1780000000123456890

# A bag with a topic whose type has no decoder (IDL-only definition), plus
# the .msg folder that decodes it — for the decoder-notice spec. The folder
# is inside the allowed roots, as POST /api/decoders requires.
"${PYTHON_CMD}" "${REPO_ROOT}/tests/fixtures/undecodable_bag.py" \
  "${E2E_ROOT}/undecodable_demo.mcap" "${E2E_ROOT}/ws/src"

# The bag whose values say when they were recorded, for the specs that check
# what a plot, a readout or a table shows (e2e/knownBag.ts). Not indexed
# here, and not named like a bag, so a scan of this folder leaves the visual
# baselines' bag list alone; the specs upload it. It starts in 2020, before
# the others, so the scene demo stays the first bag.
"${PYTHON_CMD}" "${REPO_ROOT}/tests/fixtures/known_values_bag.py" \
  "${E2E_ROOT}/known_values.fixture" 1600000000000000000

# An empty bag, one of a single message, and a robot's long topic names; also
# for the specs to upload.
"${PYTHON_CMD}" "${REPO_ROOT}/tests/fixtures/odd_bags.py" "${E2E_ROOT}"

# Pre-index so the Library page shows the bag immediately.
"${RESURRECTOR_CMD}" scan "${E2E_ROOT}" --db "${E2E_ROOT}/index.db" >/dev/null 2>&1 || true

# A robot bag with numbers to plot, for the bridge specs. Made after the scan,
# so the Library and its snapshots stay as they are; the specs find it next to
# the indexed bags.
"${PYTHON_CMD}" -c 'import sys
from resurrector.demo.sample_bag import BagConfig, generate_bag
generate_bag(sys.argv[1], BagConfig(duration_sec=20.0, num_joints=29))' \
  "${E2E_ROOT}/robot_demo.mcap"

# A child, not exec: exec would replace this shell and its cleanup trap, and
# every run would leave the folder in TMPDIR. Playwright stops the server
# with SIGTERM (webServer.gracefulShutdown in playwright.config.ts); bash
# runs a trap only once the command it waits on returns, and `wait` returns
# on the signal.
"${RESURRECTOR_CMD}" dashboard --port "${RR_E2E_PORT:-8967}" --db "${E2E_ROOT}/index.db" &
DASHBOARD_PID=$!
status=0
wait "${DASHBOARD_PID}" || status=$?
# Reaped: cleanup must not signal a pid the system may have reused.
DASHBOARD_PID=""
exit "${status}"
