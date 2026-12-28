# syntax=docker/dockerfile:1.7
# SPDX-License-Identifier: GPL-3.0-or-later
# The WebTorrent lane's qBittorrent peers: qbittorrent-nox linked to a
# libtorrent built with WebTorrent, which no published qBittorrent image is.
# The harness passes the base image, the repositories and the tags it pins;
# nothing here is a default to fall back on.
ARG DEBIAN_IMAGE
FROM ${DEBIAN_IMAGE} AS builder
ARG LIBTORRENT_GIT
ARG LIBTORRENT_TAG
ARG LIBTORRENT_REV
ARG QBITTORRENT_GIT
ARG QBITTORRENT_TAG
ARG QBITTORRENT_REV
RUN apt-get update && apt-get install -y --no-install-recommends \
      build-essential ca-certificates cmake git ninja-build pkg-config \
      libboost-dev libssl-dev zlib1g-dev \
      qt6-base-dev qt6-base-private-dev qt6-tools-dev qt6-l10n-tools && \
    rm -rf /var/lib/apt/lists/*
# libtorrent carries its WebRTC stack as submodules.
RUN git clone --depth 1 --branch "${LIBTORRENT_TAG}" --recurse-submodules --shallow-submodules \
      "${LIBTORRENT_GIT}" /src/libtorrent && \
    test "$(git -C /src/libtorrent rev-parse HEAD)" = "${LIBTORRENT_REV}"
RUN cmake -S /src/libtorrent -B /build/libtorrent -G Ninja \
      -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_STANDARD=20 -DCMAKE_INSTALL_PREFIX=/usr/local \
      -DBUILD_SHARED_LIBS=OFF -Dwebtorrent=ON -Ddeprecated-functions=OFF && \
    cmake --build /build/libtorrent && cmake --install /build/libtorrent
RUN git clone --depth 1 --branch "${QBITTORRENT_TAG}" "${QBITTORRENT_GIT}" /src/qbittorrent && \
    test "$(git -C /src/qbittorrent rev-parse HEAD)" = "${QBITTORRENT_REV}"
RUN cmake -S /src/qbittorrent -B /build/qbittorrent -G Ninja \
      -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=/out \
      -DGUI=OFF -DWEBUI=ON -DSTACKTRACE=OFF -DTESTING=OFF && \
    cmake --build /build/qbittorrent && cmake --install /build/qbittorrent
# The lane's peer script refuses a client on libtorrent 1.x or 2.0, and so
# does the build.
RUN ! grep -aqE 'libtorrent/(1\.|2\.0\.)' /out/bin/qbittorrent-nox

FROM ${DEBIAN_IMAGE}
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates libqt6core6t64 libqt6network6 libqt6sql6 libqt6sql6-sqlite libqt6xml6 \
      libssl3t64 zlib1g && \
    rm -rf /var/lib/apt/lists/*
COPY --from=builder /out/bin/qbittorrent-nox /usr/local/bin/qbittorrent-nox
RUN qbittorrent-nox --version
