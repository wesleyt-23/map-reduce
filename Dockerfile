FROM ubuntu:24.04 AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential ca-certificates python3 \
    && rm -rf /var/lib/apt/lists/*

# Install Bazelisk as "bazel" so it uses the version in .bazelversion.
ARG TARGETARCH
ADD --chmod=755 https://github.com/bazelbuild/bazelisk/releases/download/v1.31.0/bazelisk-linux-${TARGETARCH} /usr/local/bin/bazel

WORKDIR /app
COPY .bazelversion ./
RUN bazel --version

COPY MODULE.bazel MODULE.bazel.lock ./
COPY src/ src/
RUN --mount=type=cache,target=/root/.cache/bazel,sharing=locked \
    bazel --batch build //src:word_count \
    && cp bazel-bin/src/word_count /app/word_count

FROM ubuntu:24.04

COPY --from=builder /app/word_count /app/word_count

ENTRYPOINT ["/app/word_count"]
