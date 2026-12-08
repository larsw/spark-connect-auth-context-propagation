# syntax=docker/dockerfile:1
#
# The Rust walkthrough (`make demo-rust`) as an image, so it runs where there is no Rust toolchain:
# the offline bundle's `./demo.sh rust`. Built from the repository root, which
# Dockerfile.dockerignore cuts down to the two crates it needs -- client-rust/target alone runs to
# gigabytes.
FROM rust:1-bookworm AS build

# spark-connect-rs compiles Spark's .proto files in its build script, through tonic-build, which
# needs protoc (Bookworm's is 3.21; the build script needs 3.12 or later) and Google's well-known
# types, google/protobuf/any.proto and the rest, which Debian ships apart from protoc, in
# libprotobuf-dev. Without them: "google/protobuf/any.proto: File not found".
RUN apt-get update \
 && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY client-rust/Cargo.toml client-rust/Cargo.lock client-rust/
COPY client-rust/src                               client-rust/src
COPY demo/rust/Cargo.toml demo/rust/Cargo.lock     demo/rust/
COPY demo/rust/src                                 demo/rust/src

# demo/rust depends on ../../client-rust by path, so the layout above is the repository's.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/demo/rust/target \
    cargo build --release --locked --manifest-path demo/rust/Cargo.toml \
 && cp demo/rust/target/release/demo /demo

# Same Debian release as the builder, so the binary finds the glibc it was linked against. No
# OpenSSL: the client uses rustls.
FROM debian:bookworm-slim

COPY --from=build /demo /usr/local/bin/demo
ENTRYPOINT ["/usr/local/bin/demo"]
