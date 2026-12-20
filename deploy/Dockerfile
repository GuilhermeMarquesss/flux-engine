FROM rust:slim AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN --mount=type=secret,id=extra_ca \
    if [ -f /run/secrets/extra_ca ]; then cat /run/secrets/extra_ca >> /etc/ssl/certs/ca-certificates.crt; fi && \
    cargo build --locked --release --workspace && mkdir /out && cp target/release/flux target/release/flux-server /out/

FROM debian:trixie-slim
RUN mkdir /data && chown 10001:10001 /data
COPY --from=build /out/ /usr/local/bin/
COPY examples/orders.sh /demo.sh
USER 10001:10001
ENV FLUX_CONTAINER=1 FLUX_DATA_DIR=/data
ENTRYPOINT ["flux-server"]