FROM rust:1.84-slim-bookworm as builder

WORKDIR /usr/src/aeromesh
COPY . .

RUN cargo build --release

FROM debian:bookworm-slim
COPY --from=builder /usr/src/aeromesh/target/release/aeromesh /usr/local/bin/aeromesh
CMD ["aeromesh"]
