# -*- mode: makefile-gmake -*-

# Cross-compile per binary for Linux x86_64 + aarch64.
#
# Examples:
#   make all
#   make chaapar-loadgen_x86_64 RELEASE=1
#   make chaapar-loadgen_aarch64 FEATURES=rdma

BINS ?= chaapar-loadgen chaapar-controller chaapar-datastore-manager

# Map each bin to its Cargo package (workspace member).
PKG_chaapar-loadgen := chaapar-client
PKG_chaapar-controller := chaapar-smartnic
PKG_chaapar-datastore-manager := chaapar-host

X86_64_TARGET := x86_64-unknown-linux-gnu
AARCH64_TARGET := aarch64-unknown-linux-gnu

X86_64_DIR := x86_64
AARCH64_DIR := aarch64

CROSS ?= cross

FLAGS :=
PROFILE := debug
ifdef RELEASE
	FLAGS += --release
	PROFILE := release
endif

ifdef FEATURES
	FLAGS += --features $(FEATURES)
endif

.PHONY: all x86_64 aarch64 $(BINS) verify-software
all: $(addsuffix _x86_64,$(BINS)) $(addsuffix _aarch64,$(BINS))

x86_64: $(addsuffix _x86_64,$(BINS))
aarch64: $(addsuffix _aarch64,$(BINS))

$(BINS): %: %_x86_64 %_aarch64

.PHONY: %_x86_64
%_x86_64:
	$(CROSS) build --target $(X86_64_TARGET) -p $(PKG_$(patsubst %_x86_64,%,$@)) --bin $(patsubst %_x86_64,%,$@) $(FLAGS)
	mkdir -p $(X86_64_DIR)/$(PROFILE)
	cp -r target/$(X86_64_TARGET)/$(PROFILE)/$(patsubst %_x86_64,%,$@) $(X86_64_DIR)/$(PROFILE)/

.PHONY: %_aarch64
%_aarch64:
	$(CROSS) build --target $(AARCH64_TARGET) -p $(PKG_$(patsubst %_aarch64,%,$@)) --bin $(patsubst %_aarch64,%,$@) $(FLAGS)
	mkdir -p $(AARCH64_DIR)/$(PROFILE)
	cp -r target/$(AARCH64_TARGET)/$(PROFILE)/$(patsubst %_aarch64,%,$@) $(AARCH64_DIR)/$(PROFILE)/

print-env:
	@echo "PKG_CONFIG_PATH=$$PKG_CONFIG_PATH"
	@which pkg-config

verify-software:
	cargo fmt --all -- --check
	cargo clippy --all-targets --all-features -- -D warnings
	cargo test --all --all-features --locked
