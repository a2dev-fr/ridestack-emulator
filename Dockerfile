# syntax=docker/dockerfile:1

# The emulator as a static binary on a distroless base, for linux/amd64 and linux/arm64:
#   docker buildx build --platform linux/amd64,linux/arm64 .
# Built on the machine's own architecture and cross-compiled for the target (no emulation).

FROM --platform=$BUILDPLATFORM tonistiigi/xx:1.10.0 AS xx

FROM --platform=$BUILDPLATFORM rust:1.99-alpine3.24 AS build
COPY --from=xx / /
RUN apk add --no-cache clang lld
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo fetch --locked
ARG TARGETPLATFORM
RUN xx-apk add --no-cache gcc musl-dev
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/build,id=busrider-emulator-$TARGETPLATFORM \
    xx-cargo build --release --locked --target-dir ./build && \
    cp ./build/$(xx-cargo --print-target-triple)/release/busrider-emulator /busrider-emulator && \
    xx-verify --static /busrider-emulator
RUN mkdir /data

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /busrider-emulator /usr/local/bin/busrider-emulator
# A new named volume takes this folder's owner: the image's non-root user (65532).
COPY --from=build --chown=65532:65532 /data /data
ENV BUSRIDER_EMULATOR_HOST=0.0.0.0 \
    BUSRIDER_EMULATOR_PORT=5682 \
    BUSRIDER_EMULATOR_DATA_DIR=/data
VOLUME /data
EXPOSE 5682
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --start-interval=1s \
    CMD ["/usr/local/bin/busrider-emulator", "--healthcheck"]
LABEL org.opencontainers.image.title="busrider-emulator" \
      org.opencontainers.image.description="A local Azure Service Bus emulator for development and tests" \
      org.opencontainers.image.source="https://github.com/a2dev-fr/ridestack-emulator" \
      org.opencontainers.image.vendor="A2DEV" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0"
ENTRYPOINT ["/usr/local/bin/busrider-emulator"]
