FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

# ZFS userland must be compatible with the TrueNAS host kernel module.  When
# the host ships a different OpenZFS patch level, build with a matching base
# image or bind-mount matching zfsutils binaries and libraries.
RUN if [ -f /etc/apt/sources.list.d/debian.sources ]; then \
        sed -i 's/^Components: main$/Components: main contrib/' /etc/apt/sources.list.d/debian.sources; \
    fi \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates zfsutils-linux tini openssh-client \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml README.md ./
COPY app ./app
RUN pip install .

# The service runs as root only because ZFS ioctls and applying numeric
# ownership/ACLs during restore require it.  Source data is mounted read-only.
VOLUME ["/config"]
EXPOSE 8787

ENTRYPOINT ["/usr/bin/tini", "--", "nasbackup"]
CMD ["--config", "/config/config.toml", "serve"]
