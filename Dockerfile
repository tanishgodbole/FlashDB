FROM ubuntu:24.04 AS build
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential cmake python3 ca-certificates && \
    rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN cmake -S . -B /build -DCMAKE_BUILD_TYPE=Release -DFLASHDB_BUILD_TESTS=ON && \
    cmake --build /build --parallel && \
    ctest --test-dir /build --output-on-failure

FROM ubuntu:24.04 AS runtime
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    libstdc++6 redis-tools ca-certificates grep && \
    rm -rf /var/lib/apt/lists/* && \
    useradd --system --create-home --home-dir /home/flashdb flashdb && \
    mkdir -p /data && chown flashdb:flashdb /data
COPY --from=build /build/flashdb-server /usr/local/bin/flashdb-server
USER flashdb
WORKDIR /data
EXPOSE 6379
HEALTHCHECK --interval=5s --timeout=2s --start-period=5s --retries=12 \
    CMD redis-cli -h 127.0.0.1 -p 6379 ping | grep -q PONG || exit 1
ENTRYPOINT ["flashdb-server"]
CMD ["6379", "--data-dir", "/data", "--fsync", "everysec"]
