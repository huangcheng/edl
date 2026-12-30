%% Inbound eD2k TCP listener: accepts connections on the configured port
%% and hands each socket to an upload-side edl_ed2k_peer process (monitored,
%% bounded by max_peers). A port of 0 binds an ephemeral port (tests); the
%% daemon config maps listen_port 0 to "disabled" by not starting this
%% module.
-module(edl_ed2k_listen).
-behaviour(gen_server).

-export([start_link/0, start_link/1, port/1, status/1, stop/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(DEFAULT_PORT, 4662).
-define(DEFAULT_MAX_PEERS, 128).
-define(DEFAULT_HANDSHAKE_TIMEOUT_MS, 10000).
-define(DEFAULT_SEND_TIMEOUT_MS, 10000).
-define(DEFAULT_IDLE_TIMEOUT_MS, 300000).

-record(state, {
    listen :: gen_tcp:socket(),
    port :: inet:port_number(),
    share :: pid() | undefined,
    peer_opts :: map(),
    acceptor :: pid() | undefined,
    peers = #{} :: #{reference() => pid()},
    max_peers :: pos_integer()
}).

%% Opts: #{name => atom() | undefined (default edl_ed2k_listen),
%%         port => 0..65535 (default 4662), ip => ip tuple (default any),
%%         share => pid() | undefined, max_peers => pos_integer(),
%%         my_hash, my_id, my_port (default: the bound port), nickname,
%%         handshake_timeout_ms, send_timeout_ms, idle_timeout_ms,
%%         upload_rate => bytes/sec (0 = unlimited)}
-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    start_link(#{}).

-spec start_link(map()) -> {ok, pid()} | {error, term()}.
start_link(Opts) when is_map(Opts) ->
    case maps:get(name, Opts, edl_ed2k_listen) of
        undefined -> gen_server:start_link(?MODULE, Opts, []);
        Name -> gen_server:start_link({local, Name}, ?MODULE, Opts, [])
    end.

-spec port(gen_server:server_ref()) -> inet:port_number().
port(Server) ->
    gen_server:call(Server, port, 5000).

-spec status(gen_server:server_ref()) -> map().
status(Server) ->
    gen_server:call(Server, status, 5000).

-spec stop(gen_server:server_ref()) -> ok.
stop(Server) ->
    try gen_server:stop(Server, normal, 5000) of
        _ -> ok
    catch
        exit:_ ->
            case stop_pid(Server) of
                undefined -> ok;
                Pid -> exit(Pid, kill), ok
            end;
        _:_ -> ok
    end.

stop_pid(Server) when is_pid(Server) ->
    Server;
stop_pid(Name) when is_atom(Name) ->
    whereis(Name);
stop_pid({Name, Node}) when Node =:= node() ->
    whereis(Name);
stop_pid(_) ->
    undefined.

%% --- gen_server --------------------------------------------------------------

init(Opts) ->
    process_flag(trap_exit, true),
    Port = maps:get(port, Opts, ?DEFAULT_PORT),
    Ip = maps:get(ip, Opts, {0, 0, 0, 0}),
    Share = maps:get(share, Opts, undefined),
    MaxPeers = maps:get(max_peers, Opts, ?DEFAULT_MAX_PEERS),
    ListenOpts = [binary, {active, false}, {packet, raw}, {reuseaddr, true},
                  {nodelay, true}, {backlog, 128}, {ip, Ip}],
    case gen_tcp:listen(Port, ListenOpts) of
        {ok, Listen} ->
            {ok, Actual} = inet:port(Listen),
            PeerOpts = maps:merge(
                         #{share => Share,
                           %% advertises the port this listener really bound
                           my_port => Actual,
                           handshake_timeout_ms => maps:get(handshake_timeout_ms, Opts,
                                                            ?DEFAULT_HANDSHAKE_TIMEOUT_MS),
                           send_timeout_ms => maps:get(send_timeout_ms, Opts,
                                                       ?DEFAULT_SEND_TIMEOUT_MS),
                           idle_timeout_ms => maps:get(idle_timeout_ms, Opts,
                                                       ?DEFAULT_IDLE_TIMEOUT_MS),
                           upload_rate => maps:get(upload_rate, Opts, 0)},
                         maps:with([my_hash, my_id, my_port, nickname, server, kad_node], Opts)),
            Self = self(),
            Acceptor = spawn_link(fun() -> accept_loop(Listen, Self) end),
            {ok, #state{listen = Listen, port = Actual, share = Share,
                        peer_opts = PeerOpts, acceptor = Acceptor, max_peers = MaxPeers}};
        {error, Reason} ->
            {stop, {listen, Reason}}
    end.

handle_call(port, _From, S) ->
    {reply, S#state.port, S};
handle_call(status, _From, S) ->
    {reply, #{port => S#state.port, peers => map_size(S#state.peers),
              max_peers => S#state.max_peers}, S};
handle_call(_Req, _From, S) ->
    {reply, {error, unknown_call}, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({accepted, Sock}, S) ->
    case map_size(S#state.peers) >= S#state.max_peers of
        true ->
            _ = try gen_tcp:close(Sock) catch _:_ -> ok end,
            {noreply, S};
        false ->
            Opts = S#state.peer_opts,
            case edl_ed2k_peer:start_inbound(Opts) of
                {ok, Peer} ->
                    %% the peer may only use the socket once it owns it
                    case gen_tcp:controlling_process(Sock, Peer) of
                        ok ->
                            Peer ! {edl_ed2k_peer_socket, Sock},
                            Ref = erlang:monitor(process, Peer),
                            {noreply, S#state{peers = (S#state.peers)#{Ref => Peer}}};
                        {error, _} ->
                            edl_ed2k_peer:stop(Peer),
                            _ = try gen_tcp:close(Sock) catch _:_ -> ok end,
                            {noreply, S}
                    end;
                {error, _} ->
                    _ = try gen_tcp:close(Sock) catch _:_ -> ok end,
                    {noreply, S}
            end
    end;
handle_info({'DOWN', Ref, process, _Pid, _Reason}, S) ->
    {noreply, S#state{peers = maps:remove(Ref, S#state.peers)}};
handle_info({'EXIT', Acceptor, Reason}, S = #state{acceptor = Acceptor}) ->
    %% the acceptor never exits on its own (transient accept errors are
    %% retried): let the supervisor see it and restart the listener
    {stop, {acceptor, Reason}, S};
handle_info(_Info, S) ->
    {noreply, S}.

terminate(_Reason, S) ->
    _ = try gen_tcp:close(S#state.listen) catch _:_ -> ok end,
    case S#state.acceptor of
        undefined -> ok;
        Acc -> exit(Acc, kill)
    end,
    %% peers stop themselves asynchronously (each releases its share slot);
    %% waiting for them one by one could hold shutdown for a long time
    lists:foreach(fun(Peer) -> gen_server:cast(Peer, stop) end, maps:values(S#state.peers)),
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.

accept_loop(Listen, Owner) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            case gen_tcp:controlling_process(Sock, Owner) of
                ok -> Owner ! {accepted, Sock};
                {error, _} -> _ = try gen_tcp:close(Sock) catch _:_ -> ok end
            end,
            accept_loop(Listen, Owner);
        {error, closed} ->
            ok;
        {error, einval} ->
            ok;
        {error, _Transient} ->
            timer:sleep(10),
            accept_loop(Listen, Owner)
    end.
