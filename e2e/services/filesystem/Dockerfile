ARG WEAVER_IMAGE=debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS builder
RUN apt-get update && apt-get install -y --no-install-recommends gcc pkg-config libfuse3-dev && rm -rf /var/lib/apt/lists/*
COPY filesystem.c /src/filesystem.c
RUN cc -std=c11 -D_FILE_OFFSET_BITS=64 -Wall -Wextra -Werror /src/filesystem.c $(pkg-config fuse3 --cflags --libs) -o /filesystem-fixture

# This derived image is only for tests. The product image stays unchanged.
FROM ${WEAVER_IMAGE}
USER root
RUN apt-get update && apt-get install -y --no-install-recommends fuse3 python3 && rm -rf /var/lib/apt/lists/*
COPY --from=builder /filesystem-fixture /fs-fixture/filesystem
COPY run.py smoke.py regressions.py /fs-fixture/
RUN if [ -f /entrypoint.sh ]; then mv /entrypoint.sh /fs-fixture/product-entrypoint.sh; fi
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
ENV WEAVER_FS_PROFILE=unraid
ENTRYPOINT ["python3", "/fs-fixture/run.py"]
CMD ["--mount", "/fs", "--", "python3", "/fs-fixture/smoke.py", "/fs"]
