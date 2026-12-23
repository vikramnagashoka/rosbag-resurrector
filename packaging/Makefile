# RosBag Resurrector: package build system
#
# Run from the repo root as `make -C packaging <target>`, or from packaging/.
#
# Targets:
#   make build-base       Build the executable for this OS (dist/macos or dist/ubuntu)
#   make macos            Build the executable and the DMG (macOS only)
#   make ubuntu           Build the executable and the .deb (Linux only)
#   make macos-release    Same as macos (the name CI runs)
#   make ubuntu-release   Build the .deb in an Ubuntu 22.04 container, as CI does (needs Docker)
#   make test-deb         Install and start that .deb on every release the README names (needs Docker)
#   make smoke-frozen     MCP handshake + agent install --print on the built executable
#   make obfuscate        Run Pyarmor obfuscation only
#   make clean            Remove build artifacts
#
# Prerequisites:
#   pip install pyinstaller pyarmor
#   The dashboard build, from the repo root:
#     (cd resurrector/dashboard/app && npm ci && npm run build)
#   macOS: brew install create-dmg
#   Linux: sudo apt install python3-venv libpython3-dev binutils ruby && sudo gem install fpm

.PHONY: all build-base macos ubuntu macos-release ubuntu-release obfuscate clean \
	check-platform check-macos check-linux check-dashboard smoke-frozen test-deb

# The repo root, from this file's path, computed in the shell so a path with
# spaces stays one string. make's dir/abspath split on spaces, which pointed
# `make clean`'s `rm -rf` at the folder above the checkout.
ROOT := $(shell cd "$$(dirname "$(strip $(MAKEFILE_LIST))")/.." && pwd)
ifeq ($(shell test -f "$(ROOT)/pyproject.toml" && echo found),)
$(error Could not find the repo root from "$(strip $(MAKEFILE_LIST))". Run make -C packaging <target> from the repo root)
endif

# Package version defaults to pyproject.toml's; CI passes VERSION=<tag>.
VERSION ?= $(shell sed -n 's/^version = "\(.*\)"$$/\1/p' "$(ROOT)/pyproject.toml" | head -n 1)
DIST := $(ROOT)/dist
SRC := $(ROOT)/resurrector
PKG := $(ROOT)/packaging

# Detect platform. Override on the command line to see another OS's
# commands: make -n build-base UNAME=Linux
UNAME := $(shell uname -s)
ifeq ($(UNAME),Darwin)
PLATFORM := macos
else ifeq ($(UNAME),Linux)
PLATFORM := ubuntu
endif

all: check-platform $(PLATFORM)

# --- Obfuscation ---

obfuscate:
	@echo "=== Obfuscating source with Pyarmor ==="
	cd "$(ROOT)" && pyarmor gen \
		--output "$(DIST)/obfuscated" \
		--recursive \
		"$(SRC)/"
	@echo "=== Obfuscation complete ==="

# --- Executable ---

# The one PyInstaller recipe. $(1) is the dist folder the packaging script
# reads: create_dmg.sh reads dist/macos, build_deb.sh reads dist/ubuntu.
#
# The agent skills are data files, so they need --add-data: without it the
# frozen `resurrector mcp` serves no prompts and `agent install` installs no
# skills. mcp, mcp_types and cryptography are found by import analysis today;
# naming them keeps `resurrector mcp` working if an import moves behind
# importlib. `make smoke-frozen` checks the result.
#
# --onedir, because a onefile executable unpacks its libraries (400 MB) into
# the temp folder on every start: 2 to 5 s per command on Linux, and 11 to 21 s
# on macOS, which also scans each new copy. --windowed is what makes
# PyInstaller lay the folder out as an .app codesign accepts (libraries in
# Contents/Frameworks, data in Contents/Resources); the command still uses
# the terminal.
LAYOUT_macos := --onedir --noconfirm --windowed
LAYOUT_ubuntu := --onedir --noconfirm
EXE_macos := $(DIST)/macos/resurrector.app/Contents/MacOS/resurrector
EXE_ubuntu := $(DIST)/ubuntu/resurrector/resurrector

check-dashboard:
	@test -f "$(SRC)/dashboard/static/index.html" || { \
		echo "Error: no dashboard build in $(SRC)/dashboard/static." >&2; \
		echo "Build it: (cd \"$(SRC)/dashboard/app\" && npm ci && npm run build)" >&2; \
		exit 1; }

define build_binary
@echo "=== Building dist/$(1)/resurrector with PyInstaller ==="
cd "$(ROOT)" && pyinstaller \
	$(LAYOUT_$(1)) \
	--name resurrector \
	--distpath "$(DIST)/$(1)" \
	--workpath "$(DIST)/build" \
	--add-data "resurrector/bridge/web:resurrector/bridge/web" \
	--add-data "resurrector/dashboard/static:resurrector/dashboard/static" \
	--add-data "resurrector/agent/skills:resurrector/agent/skills" \
	--collect-submodules resurrector \
	--hidden-import uvicorn.workers \
	--hidden-import uvicorn.logging \
	--hidden-import uvicorn.protocols.http.auto \
	--hidden-import uvicorn.protocols.websockets.auto \
	--hidden-import uvicorn.lifespan.on \
	--hidden-import mcap \
	--hidden-import mcap.reader \
	--hidden-import polars \
	--hidden-import duckdb \
	--hidden-import starlette.responses \
	--hidden-import mcp \
	--hidden-import mcp_types \
	--hidden-import cryptography \
	--exclude-module torch \
	--exclude-module sentence_transformers \
	--exclude-module cv2 \
	--exclude-module rclpy \
	--exclude-module pytest \
	resurrector/cli/main.py
endef

build-base: check-platform check-dashboard
	$(call build_binary,$(PLATFORM))

# A stdio MCP handshake (tools, prompts, one call) and `agent install
# --print` against the built executable. Needs a Python with resurrector
# installed, for the sample bag.
smoke-frozen: check-platform
	cd "$(ROOT)" && python packaging/smoke_frozen.py "$(EXE_$(PLATFORM))"

# --- Packages ---
#
# PyInstaller builds for the OS it runs on, so each package builds only on
# its own OS: a .deb built on macOS would carry a macOS executable.

macos: check-macos check-dashboard
	$(call build_binary,macos)
	bash "$(PKG)"/macos/create_dmg.sh $(VERSION)

ubuntu: check-linux check-dashboard
	$(call build_binary,ubuntu)
	bash "$(PKG)"/ubuntu/build_deb.sh $(VERSION)

# What .github/workflows/build-packages.yml runs. (These once added Pyarmor
# obfuscation; the project is MIT open source, so it protected nothing.)
macos-release: macos

# An executable needs the glibc of the machine it was built on, or a newer
# one: built on Ubuntu 24.04 it doesn't start on 22.04 or Debian 12. So the
# release .deb is built in a container of the oldest release it supports, and
# test-deb installs and starts it on each. DOCKER_RUN takes more options, e.g.
# DOCKER_RUN="docker run --rm --platform linux/amd64".
DOCKER_RUN ?= docker run --rm
DEB_BUILD_IMAGE := ubuntu:22.04
DEB_TEST_IMAGES := ubuntu:22.04 ubuntu:24.04 debian:12

ubuntu-release: check-dashboard
	mkdir -p "$(DIST)/ubuntu"
	$(DOCKER_RUN) -v "$(ROOT):/src:ro" -v "$(DIST)/ubuntu:/out" $(DEB_BUILD_IMAGE) \
		bash /src/packaging/ubuntu/build_in_container.sh $(VERSION)

test-deb:
	for image in $(DEB_TEST_IMAGES); do \
		echo "=== $$image ==="; \
		$(DOCKER_RUN) -v "$(PKG)/ubuntu:/packaging:ro" -v "$(DIST)/ubuntu:/deb:ro" $$image \
			sh /packaging/test_deb.sh $(VERSION) || exit 1; \
	done

check-platform:
	@test -n "$(PLATFORM)" || { echo "Error: unsupported platform $(UNAME). Build on macOS or Linux." >&2; exit 1; }

check-macos:
	@test "$(UNAME)" = Darwin || { echo "Error: build the DMG on macOS. PyInstaller builds for the OS it runs on." >&2; exit 1; }

check-linux:
	@test "$(UNAME)" = Linux || { echo "Error: build the .deb on Linux. PyInstaller builds for the OS it runs on." >&2; exit 1; }

# --- Clean ---

clean:
	rm -rf "$(DIST)" "$(ROOT)/build"
	rm -f "$(ROOT)"/*.spec
	@echo "Cleaned build artifacts."
