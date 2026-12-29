# edl in a container, for live end-to-end checks and as a runtime image.
#
#   docker build -f packaging/docker/Dockerfile -t edl:live .
#   docker run --rm --entrypoint escript edl:live /opt/edl-live/live-test.escript
#   docker run --rm -p 127.0.0.1:37878:37878 edl:live            # the daemon itself
#
# The live test boots the release inside the container and drives its REST
# API and SSE stream against an origin it serves itself, so nothing but
# loopback is involved.

FROM erlang:27 AS build
WORKDIR /src
COPY . .
RUN rebar3 release

FROM erlang:27
RUN useradd --system --create-home --home-dir /var/lib/edl --shell /usr/sbin/nologin edl \
    && mkdir -p /opt/edl /var/lib/edl/downloads /var/lib/edl/log \
    && chown -R edl:edl /var/lib/edl
COPY --from=build /src/_build/default/rel/edl/ /opt/edl/
COPY packaging/docker/live-test.escript /opt/edl-live/live-test.escript
# the start script changes into the release root: relative defaults would
# point into the read-only install, so every path is given absolutely
ENV EDL_DOWNLOAD_DIR=/var/lib/edl/downloads \
    EDL_LOG_DIR=/var/lib/edl/log \
    EDL_STATE_DIR=/var/lib/edl/state \
    EDL_DHT_BOOTSTRAP=
USER edl
WORKDIR /var/lib/edl
ENTRYPOINT ["/opt/edl/bin/edl"]
CMD ["foreground"]
