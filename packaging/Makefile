# RosBag Resurrector: package build system
#
# Run from the repo root as `make -C packaging <target>`, or from packaging/.
#
# Targets:
#   make build-base       Build the executable for this OS (dist/macos or dist/ubuntu)
#   make macos            Build the executable and the DMG (macOS only)
#   make ubuntu           Build the executable and the .deb (Linux only)
#   make macos-release    Same as macos (the name CI runs)
#   make ubuntu-release   Same as ubuntu (the name CI runs)
#   make smoke-frozen     MCP handshake + agent install --print on the built executable
#   make obfuscate        Run Pyarmor obfuscation only
#   make clean            Remove build artifacts
#
# Prerequisites:
#   pip install pyinstaller pyarmor
#   The dashboard build, from the repo root:
#     (cd resurrector/dashboard/app && npm ci && npm run build)
#   macOS: brew install create-dmg
#   Ubuntu: sudo gem install fpm

.PHONY: all build-base macos ubuntu macos-release ubuntu-release obfuscate clean \
	check-platform check-macos check-linux smoke-frozen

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
define build_binary
@test -f "$(SRC)/dashboard/static/index.html" || { \
	echo "Error: no dashboard build in $(SRC)/dashboard/static." >&2; \
	echo "Build it: (cd \"$(SRC)/dashboard/app\" && npm ci && npm run build)" >&2; \
	exit 1; }
@echo "=== Building dist/$(1)/resurrector with PyInstaller ==="
cd "$(ROOT)" && pyinstaller \
	--onefile \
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

build-base: check-platform
	$(call build_binary,$(PLATFORM))

# A stdio MCP handshake (tools, prompts, one call) and `agent install
# --print` against the built executable. Needs a Python with resurrector
# installed, for the sample bag.
smoke-frozen: check-platform
	cd "$(ROOT)" && python packaging/smoke_frozen.py "$(DIST)/$(PLATFORM)/resurrector"

# --- Packages ---
#
# PyInstaller builds for the OS it runs on, so each package builds only on
# its own OS: a .deb built on macOS would carry a macOS executable.

macos: check-macos
	$(call build_binary,macos)
	bash "$(PKG)"/macos/create_dmg.sh $(VERSION)

ubuntu: check-linux
	$(call build_binary,ubuntu)
	bash "$(PKG)"/ubuntu/build_deb.sh $(VERSION)

# The release targets once added Pyarmor obfuscation. The project is MIT
# open source, so obfuscation protected nothing and cost Pyarmor license
# fees past the free tier (v0.3.1); they are now the same builds under the
# names .github/workflows/build-packages.yml runs.
macos-release: macos

ubuntu-release: ubuntu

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
