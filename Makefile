# make             build target/release/rorrim
# make check       run the tests
# make install     copy the binary to $(DESTDIR)$(BINDIR)
# make uninstall   remove it
# make clean       remove target/
# make distclean   also remove config.mk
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

.PHONY: all check test install uninstall clean distclean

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
	rm -rf target

distclean: clean
	rm -f config.mk
