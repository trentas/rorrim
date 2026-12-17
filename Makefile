# make             build target/release/rorrim
# make check       run the tests
# make install     copy the binary to $(DESTDIR)$(BINDIR)
# make uninstall   remove it
# make clean       remove target/ and dist/
# make distclean   also remove config.mk
# make snapshot    build the release archives and Homebrew cask into dist/,
#                  publishing nothing (needs goreleaser, zig, cargo-zigbuild
#                  and the rustup targets in .github/workflows/release.yml)
#
# Releases are made by CI when a vX.Y.Z tag is pushed: it publishes the
# GitHub release and updates the cask in trentas/homebrew-tap.
#
# ./configure is optional: it checks the tools and writes config.mk.
# Variables can also be given on the command line: make install PREFIX=/usr

PREFIX = /usr/local
BINDIR = $(PREFIX)/bin
CARGO = cargo
CARGOFLAGS = --locked
INSTALL = install

-include config.mk

BIN = target/release/rorrim
SOURCES = Cargo.toml Cargo.lock $(shell find src -name '*.rs')

.PHONY: all check test install uninstall clean distclean snapshot

# cargo decides what to rebuild, so always ask it. The touch marks the binary
# as newer than the sources even when cargo had nothing to do (say, after an
# edit to Cargo.toml that changes no code).
all:
	$(CARGO) build --release $(CARGOFLAGS)
	@touch $(BIN)

# install builds only when the binary is missing or older than the sources,
# so "make && sudo make install" never runs cargo as root.
$(BIN): $(SOURCES)
	$(CARGO) build --release $(CARGOFLAGS)
	@touch $(BIN)

check test:
	$(CARGO) test $(CARGOFLAGS)

install: $(BIN)
	$(INSTALL) -d "$(DESTDIR)$(BINDIR)"
	$(INSTALL) -m 755 $(BIN) "$(DESTDIR)$(BINDIR)/rorrim"

uninstall:
	rm -f "$(DESTDIR)$(BINDIR)/rorrim"

clean:
	rm -rf target dist

distclean: clean
	rm -f config.mk

snapshot:
	HOMEBREW_TAP_DEPLOY_KEY=unused goreleaser release --snapshot --clean --skip=publish
