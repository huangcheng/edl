FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
    amule-daemon amule-utils python3 erlang-base erlang-dev erlang-public-key erlang-ssl erlang-inets \
    && apt-get clean
