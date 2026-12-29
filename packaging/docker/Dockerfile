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
    && mkdir -p /opt/edl /var/lib/edl/downloads /var/lib/edl/log /var/lib/edl/state \
    && chown -R edl:edl /var/lib/edl
COPY --from=build /src/_build/default/rel/edl/ /opt/edl/
COPY packaging/docker/live-test.escript /opt/edl-live/live-test.escript
# the start script changes into the release root: relative defaults would
# point into the read-only install, so every path is given absolutely.
# The API listens on all interfaces INSIDE the container so a published
# port reaches it: publish it on the host's loopback only (-p 127.0.0.1:...)
# and set EDL_API_TOKEN for anything beyond that - on a non-loopback
# listener the loopback Host check of the DNS-rebinding defence does not
# apply. The DHT node is off: a container here is a daemon, not a peer.
ENV EDL_DOWNLOAD_DIR=/var/lib/edl/downloads \
    EDL_LOG_DIR=/var/lib/edl/log \
    EDL_STATE_DIR=/var/lib/edl/state \
    EDL_API_IP=0.0.0.0 \
    EDL_DHT_ENABLED=false
USER edl
WORKDIR /var/lib/edl
ENTRYPOINT ["/opt/edl/bin/edl"]
CMD ["foreground"]
