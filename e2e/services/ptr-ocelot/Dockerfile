# Ocelot (OPSnet) for the private-tracker rig (profile private-tracker-ocelot).
#
# Build context: the Ocelot clone at commit d254fcad6e11a0d7cb60c781403ab8b0daa3526d
# (PTR_VENDOR_DIR/ocelot, one commit past tag 3.1.0); ptr-rig refuses to build
# from a checkout that is not exactly that commit.
# Fetches: deb.debian.org (apt: the toolchain and the libraries Ocelot links).
# Builds natively on amd64; the rig runs this profile on an amd64 host.
#
# Base image pinned by multi-arch index digest (resolved 2026-10-28).
FROM docker.io/library/debian:bookworm-slim@sha256:99c0b25c46d0214d5a2091092e7908907dcaecd6a962cde0ac700acee222b6f3

RUN apt-get update \
    && apt-get install --no-install-recommends -y \
        build-essential \
        cmake \
        default-libmysqlclient-dev \
        libboost-iostreams-dev \
        libboost-system-dev \
        libev-dev \
        libfmt-dev \
        libjemalloc-dev \
        libmysql++-dev \
        netcat-traditional \
        pkg-config \
    && rm -rf /var/lib/apt/lists/*

COPY . /srv
WORKDIR /srv
# The rig mounts its own ocelot.conf (services/ptr-ocelot/ocelot.conf).
RUN cmake -S /srv -B /srv/build \
    && make -C build \
    && mv /srv/build/ocelot /srv/ocelot \
    && rm -rf /srv/build \
    && apt-get purge -y build-essential cmake pkg-config \
    && apt-get autoremove -y \
    && apt-get clean -y \
    && mkdir -p /tmp/ocelot

EXPOSE 34000
CMD ["/srv/ocelot"]
