FROM python:3.12-slim-bookworm AS ltfs-build
ARG LTFS_REF=7d0de7c0a71296353160f4c5bc082fec9af04e5c
RUN apt-get update && apt-get install -y --no-install-recommends \
    git ca-certificates build-essential automake autoconf libtool pkg-config \
    libicu-dev icu-devtools libxml2-dev uuid-dev libfuse-dev libsnmp-dev \
    && rm -rf /var/lib/apt/lists/*
RUN git init /src && cd /src \
    && git remote add origin https://github.com/LinearTapeFileSystem/ltfs.git \
    && git fetch --depth=1 origin "$LTFS_REF" && git checkout --detach FETCH_HEAD \
    && git submodule update --init --depth=1 \
    && cp .github/workflows/icu-config /usr/local/bin/icu-config \
    && chmod +x /usr/local/bin/icu-config \
    && ./autogen.sh && ./configure --prefix=/opt/ltfs --sysconfdir=/opt/ltfs/etc --enable-fast \
    && make -j2 && make install \
    && install -D LICENSE /opt/ltfs/share/licenses/ltfs/LICENSE \
    && cp NOTICES /opt/ltfs/share/licenses/ltfs/NOTICES \
    && git rev-parse HEAD > /opt/ltfs/share/licenses/ltfs/source-commit

COPY deploy/docker/ltfs-protected-read.patch /tmp/ltfs-protected-read.patch
RUN cd /src && git apply --check /tmp/ltfs-protected-read.patch \
    && git apply /tmp/ltfs-protected-read.patch && make -j2 && make install \
    && cp /tmp/ltfs-protected-read.patch /opt/ltfs/share/licenses/ltfs/

FROM python:3.12-slim-bookworm
ARG DEBIAN_MIRROR=http://deb.debian.org/debian
ENV container=docker PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN sed -i "s|http://deb.debian.org/debian$|${DEBIAN_MIRROR}|" /etc/apt/sources.list.d/debian.sources \
    && apt-get update && apt-get install -y --no-install-recommends \
    systemd systemd-sysv dbus python3 util-linux procps lsscsi sg3-utils mt-st \
    fuse libxml2 libicu72 libsnmp40 ca-certificates ffmpeg \
    && rm -rf /var/lib/apt/lists/* \
    && systemctl mask systemd-udevd.service systemd-udev-trigger.service \
       systemd-remount-fs.service getty.target console-getty.service \
    && truncate -s 0 /etc/machine-id
RUN apt-get update && apt-get install -y --no-install-recommends pciutils \
    && rm -rf /var/lib/apt/lists/*
COPY --from=ltfs-build /opt/ltfs /opt/ltfs
RUN echo /opt/ltfs/lib > /etc/ld.so.conf.d/ltfs.conf && ldconfig \
    && ln -s /opt/ltfs/bin/ltfs /usr/local/bin/ltfs \
    && ln -s /opt/ltfs/bin/mkltfs /usr/local/bin/mkltfs
COPY app/ /srv/tape/app/
RUN chmod 0750 /srv/tape/app
COPY deploy/docker/entrypoint.py /usr/local/sbin/tape-container-entrypoint
COPY deploy/docker/ltfs-mount.py /usr/local/sbin/tape-container-ltfs
COPY deploy/host/fnos-ltfs-wait.py /usr/local/sbin/fnos-ltfs-wait.py
COPY deploy/docker/*.service /etc/systemd/system/
RUN chmod 0755 /usr/local/sbin/tape-container-* \
    && systemctl enable fnos-tape-monitor.service
EXPOSE 19092
STOPSIGNAL SIGRTMIN+3
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s \
    CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:19092/healthz', timeout=8).read()"
ENTRYPOINT ["/usr/local/sbin/tape-container-entrypoint"]
