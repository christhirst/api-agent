# ------------------------------------------------------------------------------
# Build Stage
# ------------------------------------------------------------------------------
FROM docker.io/library/rust:1-bookworm AS builder

WORKDIR /usr/src/app

# Install native build tools required by aws-lc-sys / cmake
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake pkg-config \
    && rm -rf /var/lib/apt/lists/*

# Copy manifests, build script, proto definitions, and source files
COPY Cargo.toml Cargo.lock* build.rs ./
COPY proto ./proto
COPY src ./src

# Build release binary
RUN cargo build --release --bin api-agent

# Create empty data directory for embedded SurrealKV mount point
RUN mkdir -p /tmp/empty-data

# ------------------------------------------------------------------------------
# Runtime Stage
# ------------------------------------------------------------------------------
FROM gcr.io/distroless/cc-debian12 AS runtime

WORKDIR /app

# Copy release binary from builder stage
COPY --from=builder /usr/src/app/target/release/api-agent /usr/local/bin/api-agent

# Copy configuration files
COPY --chown=nonroot:nonroot config/default.toml config/embedded.toml config/local.toml.example /app/config/

# Copy empty data directory for embedded SurrealKV mount point
COPY --from=builder --chown=nonroot:nonroot /tmp/empty-data /app/data

USER nonroot:nonroot

ENV RUST_LOG=info
ENV HTTP_ADDR=0.0.0.0:8080
ENV GRPC_ADDR=0.0.0.0:50051

# Expose HTTP and gRPC server ports
EXPOSE 8080 50051

# Default entrypoint starts the api-agent server
ENTRYPOINT ["/usr/local/bin/api-agent"]
