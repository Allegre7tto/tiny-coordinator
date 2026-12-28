.PHONY: all build test clean help

all: build

build:
	cargo build --locked --release -p server

test:
	cargo test --locked --workspace

clean:
	cargo clean

help:
	@echo "Targets:"
	@echo "  build    Build coordinator"
	@echo "  test     Run all tests"
	@echo "  clean    Clean build artifacts"
