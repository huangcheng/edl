FROM erlang:27
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends python3-libtorrent transmission-daemon transmission-cli qbittorrent-nox && apt-get clean
WORKDIR /lab
COPY rebar.config rebar.lock ./
COPY apps apps
RUN rebar3 compile
COPY packaging/bt-lab.py .
USER 65534
ENTRYPOINT ["python3","-u","bt-lab.py"]
