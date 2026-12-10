FROM debian:bookworm-slim AS base
RUN apt-get update && apt-get install -y --no-install-recommends bash iproute2 && rm -rf /var/lib/apt/lists/*

FROM base AS node
COPY --from=prototype:dev /bin/node /bin/node
COPY --from=prototype:dev /bin/stale-invoke /bin/stale-invoke

FROM base AS etcd
COPY --from=gcr.io/etcd-development/etcd:v3.5.21 /usr/local/bin/etcd /usr/local/bin/etcd

FROM base AS garage
COPY --from=dxflrs/garage:v2.3.0 /garage /garage

FROM base AS gateway
COPY --from=traefik:v3.5 /usr/local/bin/traefik /usr/local/bin/traefik

FROM postgres:17.6-bookworm AS postgres
RUN apt-get update && apt-get install -y --no-install-recommends iproute2 && rm -rf /var/lib/apt/lists/*

FROM prototype-forecast:dev AS forecast
RUN apt-get update && apt-get install -y --no-install-recommends iproute2 && rm -rf /var/lib/apt/lists/*

FROM prototype-loadgen:dev AS loadgen
RUN apt-get update && apt-get install -y --no-install-recommends iproute2 && rm -rf /var/lib/apt/lists/*
