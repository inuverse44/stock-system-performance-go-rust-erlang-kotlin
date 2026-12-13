FROM rust:1.97.0@sha256:b92b8c8574f8f3b207fcb0912fb3e2de4041580b5934d90312d53938c9a038a9 AS build
RUN rustup target add x86_64-unknown-linux-musl
WORKDIR /src
COPY rust/ rust/
WORKDIR /src/rust
RUN cargo build --release --locked --target x86_64-unknown-linux-musl

FROM scratch
COPY --from=build /src/rust/target/x86_64-unknown-linux-musl/release/stock-proto /stock
ENTRYPOINT ["/stock"]
