FROM python:3.12-slim-bookworm AS zfs-build
ARG NASB_OPENZFS_REF
RUN apt-get update && apt-get install -y --no-install-recommends \
    autoconf automake build-essential ca-certificates gettext git libaio-dev libblkid-dev \
    libssl-dev libtirpc-dev libtool libudev-dev pkg-config uuid-dev zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*
# Build userland only from the exact trusted revision that matches the host.
RUN set -eux; \
    test "${#NASB_OPENZFS_REF}" -eq 40; \
    case "$NASB_OPENZFS_REF" in *[!0-9a-f]*) exit 1;; esac; \
    git init /zfs; cd /zfs; \
    git fetch --depth=1 https://github.com/openzfs/zfs.git "$NASB_OPENZFS_REF"; \
    git checkout --detach FETCH_HEAD; \
    test "$(git rev-parse HEAD)" = "$NASB_OPENZFS_REF"; \
    grep -q 'Sy zoned_uid' man/man7/zfsprops.7; \
    sh autogen.sh; \
    ./configure --with-config=user --prefix=/usr/local --sysconfdir=/etc; \
    make -j2; \
    make install DESTDIR=/zfs-install

FROM python:3.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates libaio1 libblkid1 libssl3 libtirpc3 libudev1 libuuid1 tini zlib1g \
    && rm -rf /var/lib/apt/lists/*
COPY --from=zfs-build /zfs-install/usr/local /usr/local
RUN ldconfig && ldd /usr/local/sbin/zfs >/tmp/ldd-zfs \
    && ! grep -q 'not found' /tmp/ldd-zfs && rm /tmp/ldd-zfs

WORKDIR /app
COPY pyproject.toml README.md ./
COPY app ./app
COPY config/config.example.toml /config/config.toml
COPY scripts/dind-app-check.py /usr/local/libexec/dind-app-check.py
RUN pip install . && mkdir -p /config/data /restore

EXPOSE 8787
ENTRYPOINT ["/usr/bin/tini", "--", "nasbackup"]
CMD ["--config", "/config/config.toml", "serve", "--host", "0.0.0.0", "--port", "8787"]
