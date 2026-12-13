FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock rustfmt.toml ./
COPY crates ./crates
RUN cargo build --release --locked -p windlet-memorising

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /src/target/release/windlet-memorising /windlet-memorising
ENTRYPOINT ["/windlet-memorising"]
