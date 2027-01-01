%% Mainline DHT node (BEP-5) under the BEP-42 node-ID security model.
%%
%% One gen_server owns the UDP socket. It answers the four KRPC queries,
%% feeds the routing table (`edl_bt_dht_table`) from every node seen
%% alive (a full bucket gets its oldest entry pinged; a dead oldest is
%% replaced), runs iterative lookups (α = 3 in flight, K = 8 closest) for
%% get_peers/find_node, and sends announce_peer with the tokens the
%% looked-up nodes handed out. Transactions time out after 2 s and are
%% retried once. Every table, list and map in the state is bounded.
%%
%% Tokens are the first 8 bytes of SHA-1(secret ‖ IP); the secret rotates
%% every 5 minutes and the previous one stays valid for one rotation.
%% Announced peers are kept for 15 minutes.
%%
%% Every datagram is untrusted: malformed messages are dropped, a node ID
%% must satisfy BEP-42 for the address it came from (local addresses are
%% exempt), a response counts only when it arrives from the address the
%% query was sent to, and values/nodes entries are validated before they
%% are stored or dialled. The node ID is persisted in the state dir.
%%
%% Lookup clients (`announce/3,4`) receive `{dht_peers, InfoHash,
%% [{Addr, Port}]}` when the lookup finishes, also when it found nothing.
-module(edl_bt_dht_node).
-behaviour(gen_server).

-export([start_link/0, start_link/1]).
-export([add_node/2, add_node/3, announce/2, announce/3, announce/4, port/0, port/1, serving/2, serving/3,
         status/0, status/1, lookup_async/3, lookup_async/4, serving_async/2, withdraw/2, add_node_async/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(ALPHA, 3).
-define(K, 8).
%% Keep a bounded reserve behind the BEP-5 closest-node search window.
-define(CANDIDATES, 3 * ?K).
-define(QUERY_BUDGET, 128).
-define(TX_TIMEOUT, 2000).
-define(LOOKUP_TIMEOUT, 30000).
-define(MAX_TRANSACTIONS, 128).
-define(MAX_LOOKUPS, 8).
-define(MAX_HASHES, 256).
-define(MAX_PEERS_PER_HASH, 64).
-define(MAX_SERVING_PEERS, 50).
-define(MAX_REPLY_PEERS, 50).
-define(PEER_TTL, 15 * 60 * 1000).
-define(SECRET_ROTATE, 5 * 60 * 1000).
-define(REFRESH_INTERVAL, 15 * 60 * 1000).
-define(BOOTSTRAP_INTERVAL, 60000).
-define(TICK_INTERVAL, 60000).
-define(DEFAULT_BOOTSTRAP, [{<<"router.bittorrent.com">>, 6881},
                            {<<"router.utorrent.com">>, 6881},
                            {<<"dht.transmissionbt.com">>, 6881}]).
-define(IP_VOTES, 3).                       %% distinct responders that must agree on our address (BEP-42)
-define(ID_CHANGE_COOLDOWN, 10 * 60 * 1000). %% at most one node ID change per window
-define(ID_FILE, <<"dht.id">>).

-type addr() :: inet:ip_address().
-type peer() :: {addr(), inet:port_number()}.
-type node_entry() :: {binary() | undefined, addr(), inet:port_number()}.

-record(lookup, {
    ref :: reference(),
    kind :: find_node | get_peers,
    target :: binary(),
    info_hash = undefined :: binary() | undefined,
    client = undefined :: pid() | undefined,
    announce_port = undefined :: pos_integer() | undefined,
    shortlist = [] :: [node_entry()],
    queried = #{} :: #{peer() => true},
    report = undefined,
    sent = 0,
    replies = 0,
    inflight = 0 :: non_neg_integer(),
    peers = [] :: [peer()],
    tokened = [] :: [{binary(), addr(), inet:port_number(), binary()}],
    timer :: reference()
}).

-record(state, {
    sock :: port(),
    family = inet,
    snapshot = undefined,
    port :: inet:port_number(),
    id :: binary(),
    id_ip = undefined :: addr() | undefined,
    state_dir :: binary(),
    table :: edl_bt_dht_table:table(),
    tx_timeout = ?TX_TIMEOUT :: pos_integer(),
    lookup_timeout = ?LOOKUP_TIMEOUT :: pos_integer(),
    bootstrap = [] :: [{binary() | addr(), inet:port_number()}],
    bootstrap_addrs = [] :: [peer()],
    resolver_ref :: reference() | undefined,
    last_bootstrap = 0 :: integer(),
    %% bucket index => the node waiting for the oldest entry's ping to fail
    candidates = #{} :: #{non_neg_integer() => {binary(), addr(), inet:port_number()}},
    transactions = #{} :: #{binary() => map()},
    lookups = #{} :: #{reference() => #lookup{}},
    %% info_hash => Peer => ExpiresMs (peers behind one IP differ by port)
    announces = #{} :: #{binary() => #{peer() => integer()}},
    %% info_hash => connected peers of our own torrents, answered in get_peers
    serving = #{} :: #{binary() => [peer()]},
    secrets :: {binary(), binary()},
    secret_rotated :: integer(),
    %% BEP-42: our address as responders reported it in `ip`, by voter
    ip_votes = #{} :: #{addr() => #{peer() => true}},
    id_changed = undefined :: integer() | undefined,
    refreshed = #{} :: #{non_neg_integer() => integer()},
    tick :: reference() | undefined
}).

%%-----------------------------------------------------------------------------
%% API
%%-----------------------------------------------------------------------------

%% Opts: #{name => atom() | undefined (default edl_bt_dht_node),
%%         port => 0..65535, bootstrap => [{Host, Port}], state_dir => binary(),
%%         external_ip => inet:ip_address() | undefined}. Unset keys fall back to the
%%         `edl_dht` application environment, then to `edl_engine` defaults.
-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    start_link(#{}).

-spec start_link(map()) -> {ok, pid()} | {error, term()}.
start_link(Opts) when is_map(Opts) ->
    case maps:get(name, Opts, edl_bt_dht_node) of
        undefined -> gen_server:start_link(?MODULE, Opts, []);
        Name -> gen_server:start_link({local, Name}, ?MODULE, Opts, [])
    end.

%% Ping a node so its ID is learned and it enters the routing table.
-spec add_node(addr(), inet:port_number()) -> ok | {error, term()}.
add_node(Addr, Port) when tuple_size(Addr) =:= 8 ->
    add_node(edl_bt_dht_node6, Addr, Port);
add_node(Addr, Port) ->
    add_node(edl_bt_dht_node, Addr, Port).

add_node_async(Addr, Port) ->
    Node = case tuple_size(Addr) of 8 -> edl_bt_dht_node6; _ -> edl_bt_dht_node end,
    gen_server:cast(Node, {add_node, Addr, Port}).

-spec add_node(gen_server:server_ref(), addr(), inet:port_number()) -> ok | {error, term()}.
add_node(Server, Addr, Port) ->
    gen_server:call(Server, {add_node, Addr, Port}).

%% Look up peers for InfoHash. The lookup's peers are announced to the
%% closest nodes that answered (Port is our BitTorrent listen port), and
%% Client (a pid or undefined) receives `{dht_peers, InfoHash, Peers}`.
-spec announce(binary(), pos_integer() | undefined) -> ok | {error, term()}.
announce(InfoHash, Port) ->
    announce(InfoHash, Port, undefined).

-spec announce(binary(), pos_integer() | undefined, pid() | undefined) -> ok | {error, term()}.
announce(InfoHash, Port, Client) ->
    also_v6({announce, InfoHash, Port, Client}),
    announce(edl_bt_dht_node, InfoHash, Port, Client).

%% Torrents must remain responsive when the node is busy. Passing no
%% port performs get_peers without a second announce_peer publication.
lookup_async(InfoHash,Port,Client) ->
    cast_nodes({announce,InfoHash,Port,Client}).

%% Correlate dual-stack replies without disclosing routing or peer identities.
lookup_async(InfoHash,Port,Client,Tag) when is_reference(Tag), is_pid(Client) ->
    cast_nodes({lookup_report,InfoHash,Port,Client,Tag}).

serving_async(InfoHash, Peers) ->
    cast_nodes({serving, InfoHash, Peers}).

withdraw(InfoHash, Client) ->
    cast_nodes({withdraw, InfoHash, Client}).

cast_nodes(Msg) ->
    also_v6(Msg),
    gen_server:cast(edl_bt_dht_node,Msg).

-spec announce(gen_server:server_ref(), binary(), pos_integer() | undefined, pid() | undefined) ->
          ok | {error, term()}.
announce(Server, InfoHash, Port, Client) ->
    gen_server:call(Server, {announce, InfoHash, Port, Client}).

%% The peers currently connected to one of our torrents; get_peers for
%% InfoHash returns them first. An empty list clears the entry.
-spec serving(binary(), [peer()]) -> ok | {error, term()}.
serving(InfoHash, Peers) ->
    also_v6({serving, InfoHash, Peers}),
    serving(edl_bt_dht_node, InfoHash, Peers).

also_v6(Request) ->
    case whereis(edl_bt_dht_node6) of
        undefined -> ok;
        Pid -> gen_server:cast(Pid, Request)
    end.

-spec serving(gen_server:server_ref(), binary(), [peer()]) -> ok | {error, term()}.
serving(Server, InfoHash, Peers) ->
    gen_server:call(Server, {serving, InfoHash, Peers}).

-spec status() -> map().
status() ->
    status(edl_bt_dht_node).

-spec status(gen_server:server_ref()) -> map().
status(Server) ->
    gen_server:call(Server, status).

%%-----------------------------------------------------------------------------
%% init
%%-----------------------------------------------------------------------------

init(Opts) ->
    %% terminate/2 must run on supervisor shutdown: it unpublishes the port
    process_flag(trap_exit, true),
    ConfigPort = maps:get(port, Opts,
                          application:get_env(edl_dht, port,
                                              application:get_env(edl_engine, listen_port, 6881))),
    Family = maps:get(family,Opts,inet),
    Bind = maps:get(ip,Opts,undefined),
    case open(ConfigPort,Family,Bind) of
        {ok, Sock, Actual} ->
            StateDir = maps:get(state_dir, Opts, application:get_env(edl_engine, state_dir, <<"./state">>)),
            DefaultIp = case Family of
                inet -> application:get_env(edl_dht, external_ip, undefined);
                inet6 -> Bind
            end,
            ExternalIp = maps:get(external_ip,Opts,DefaultIp),
            {Id, Ip} = load_id(StateDir, ExternalIp, Family),
            Bootstrap = maps:get(bootstrap, Opts, application:get_env(edl_dht, bootstrap, ?DEFAULT_BOOTSTRAP)),
            Now = now_ms(),
            Snapshot = case maps:get(name,Opts,edl_bt_dht_node) of
                Name when Name =:= edl_bt_dht_node; Name =:= edl_bt_dht_node6 ->
                    ets:new(snapshot_name(Family), [named_table,protected]);
                _ -> undefined
            end,
            S = #state{family = Family, snapshot = Snapshot, sock = Sock, port = Actual, id = Id, id_ip = Ip, state_dir = StateDir,
                       table = edl_bt_dht_table:new(Id),
                       tx_timeout = maps:get(tx_timeout, Opts, ?TX_TIMEOUT),
                       lookup_timeout = maps:get(lookup_timeout, Opts, ?LOOKUP_TIMEOUT),
                       bootstrap = Bootstrap,
                       bootstrap_addrs = [{A, P} || {A, P} <- Bootstrap, member_ip(A,Family)],
                       last_bootstrap = Now,
                       secrets = {secret(), secret()}, secret_rotated = Now,
                       tick = erlang:send_after(?TICK_INTERVAL, self(), tick)},
            self() ! bootstrap,
            %% the registered node's port is what torrents tell their peers
            %% (BEP-5 port message); other instances leave it alone. The
            %% publisher is recorded so a stale shutdown cannot withdraw it.
            case maps:get(name, Opts, edl_bt_dht_node) of
                Registered when Registered =:= edl_bt_dht_node; Registered =:= edl_bt_dht_node6 ->
                    persistent_term:put(port_key(Family), {self(), Actual});
                _ -> ok
            end,
            {ok, S};
        {error, Reason} ->
            {stop, {udp_open, Reason}}
    end.

%% The UDP port of the registered node, undefined when it is not running
%% (a publisher that died without running terminate/2 counts as gone, and
%% an entry in an older format is ignored rather than crashing callers).
-spec port() -> inet:port_number() | undefined.
port() -> port(inet).

port_key(inet) -> {edl,dht_port};
port_key(inet6) -> {edl,dht_port6}.

port(Family) ->
    case persistent_term:get(port_key(Family), undefined) of
        {Publisher, Port} when is_pid(Publisher) ->
            case is_process_alive(Publisher) of
                true -> Port;
                false -> undefined
            end;
        _ ->
            undefined
    end.

open(Port, Family, Bind) ->
    Opts = [Family, binary, {active, once}, {reuseaddr, true}]
           ++ [{ipv6_v6only,true} || Family =:= inet6]
           ++ [{ip,Bind} || Bind =/= undefined],
    case gen_udp:open(Port, Opts) of
        {ok, Sock} ->
            {ok, Actual} = inet:port(Sock),
            {ok, Sock, Actual};
        {error, Reason} when Port =/= 0 ->
            logger:warning("edl: DHT port ~p unavailable (~0p); using an ephemeral port", [Port, Reason]),
            case gen_udp:open(0, Opts) of
                {ok, Sock} ->
                    {ok, Actual} = inet:port(Sock),
                    {ok, Sock, Actual};
                {error, Reason2} ->
                    {error, Reason2}
            end;
        {error, Reason} ->
            {error, Reason}
    end.

%% The node ID outlives restarts. A BEP-42 ID is bound to the address it
%% was generated for: a configured external address that differs from the
%% persisted one means a new ID; without any known external address the
%% ID is random (public nodes may then ignore us until one is configured).
load_id(StateDir, ExternalIp, Family) ->
    File = id_file(StateDir,Family),
    case file:read_file(File) of
        {ok, Bin} ->
            case persisted_id(Bin) of
                {ok, Id, Ip} when ExternalIp =:= undefined; ExternalIp =:= Ip ->
                    {Id, Ip};
                _ ->
                    create_id(File, ExternalIp)
            end;
        _ ->
            create_id(File, ExternalIp)
    end.

persisted_id(Bin) ->
    Parsed = try binary_to_term(Bin, [safe])
             catch _:_ -> bad
             end,
    case Parsed of
        {v1, Id, Ip} when is_binary(Id), byte_size(Id) =:= 20 ->
            case Ip =:= undefined orelse inet:is_ip_address(Ip) of
                true -> {ok, Id, Ip};
                false -> error
            end;
        _ ->
            error
    end.

id_file(Dir, inet) -> filename:join(Dir, ?ID_FILE);
id_file(Dir, inet6) -> filename:join(Dir, <<"dht6.id">>).

member_ip(Ip,inet) -> inet:is_ipv4_address(Ip);
member_ip(Ip,inet6) -> inet:is_ipv6_address(Ip).

create_id(File, ExternalIp) ->
    Id = case ExternalIp of
             undefined -> crypto:strong_rand_bytes(20);
             Ip -> edl_bt_dht_id:generate(Ip, rand:uniform(256) - 1, crypto:strong_rand_bytes(16))
         end,
    _ = filelib:ensure_dir(File),
    case file:write_file(File, term_to_binary({v1, Id, ExternalIp})) of
        ok ->
            ok;
        {error, Reason} ->
            logger:warning("edl: cannot persist the DHT node ID (~0p)", [Reason])
    end,
    {Id, ExternalIp}.

%%-----------------------------------------------------------------------------
%% Server callbacks
%%-----------------------------------------------------------------------------

handle_call(status, _From, S) ->
    {reply, build_status(S), S};
handle_call({announce, InfoHash, Port, Client}, _From, S)
  when byte_size(InfoHash) =:= 20,
       Port =:= undefined orelse (is_integer(Port) andalso Port > 0 andalso Port =< 65535),
       Client =:= undefined orelse is_pid(Client) ->
    Extra = #{info_hash => InfoHash, client => Client, announce_port => Port},
    case start_lookup(get_peers, InfoHash, Extra, S) of
        {ok, Ref, S2} -> {reply, ok, lookup_step(Ref, S2)};
        {error, busy} -> {reply, {error, busy}, S}
    end;
handle_call({serving, InfoHash, Peers}, _From, #state{serving = Serving} = S)
  when byte_size(InfoHash) =:= 20, is_list(Peers) ->
    Valid = lists:usort([P || {A, Pt} = P <- Peers, member_ip(A,S#state.family), is_integer(Pt), Pt > 0, Pt =< 65535]),
    Serving2 = case Valid of
                   [] -> maps:remove(InfoHash, Serving);
                   _ -> maps:put(InfoHash, lists:sublist(Valid, ?MAX_SERVING_PEERS), Serving)
               end,
    {reply, ok, S#state{serving = Serving2}};
handle_call({add_node, Addr, Port}, _From, S) when is_tuple(Addr), is_integer(Port), Port > 0, Port =< 65535 ->
    case member_ip(Addr,S#state.family) of
        true -> {reply, ok, ping(Addr, Port, S)};
        false -> {reply,{error,bad_address},S}
    end;
handle_call(_Other, _From, S) ->
    {reply, {error, bad_request}, S}.

%% A paused torrent must not publish from a late get_peers reply.
%% Outstanding transactions retain their own timeouts and lookup_answer
%% ignores references that no longer exist.
handle_cast({withdraw, Hash, Owner}, #state{lookups = Lookups, serving = Serving} = S) ->
    Keep = maps:filter(fun
        (_, #lookup{info_hash = IH, client = Client, timer = Timer})
          when IH =:= Hash, Client =:= Owner ->
            erlang:cancel_timer(Timer),
            false;
        (_, _) -> true
    end, Lookups),
    {noreply, S#state{lookups = Keep, serving = maps:remove(Hash, Serving)}};
handle_cast({lookup_report,Hash,Port,Client,Tag}, S)
  when byte_size(Hash) =:= 20, is_pid(Client), is_reference(Tag),
       Port =:= undefined orelse (is_integer(Port) andalso Port > 0 andalso Port =< 65535) ->
    Extra = #{info_hash => Hash,client => Client,announce_port => Port,report => Tag},
    case start_lookup(get_peers,Hash,Extra,S) of
        {ok,Ref,Next} -> {noreply,lookup_step(Ref,Next)};
        {error,busy} ->
            Client ! {dht_report,Tag,Hash,[],0,0,edl_bt_dht_table:size(S#state.table),true},
            {noreply,S}
    end;
handle_cast(Msg, S) when element(1,Msg) =:= serving; element(1,Msg) =:= announce;
                         element(1,Msg) =:= add_node ->
    {reply,_,Next} = handle_call(Msg,undefined,S),
    {noreply,Next};
handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({udp, Sock, Addr, Port, Data}, #state{sock = Sock} = S) ->
    Next = on_datagram(Data, Addr, Port, S),
    ok = inet:setopts(Sock,[{active,once}]),
    {noreply, Next};
handle_info({udp, _Sock, _Addr, _Port, _Data}, S) ->
    {noreply, S};
handle_info({timeout, _Timer, {tx_timeout, Tid}}, S) ->
    {noreply, on_tx_timeout(Tid, S)};
handle_info({timeout, _Timer, {lookup_timeout, Ref}}, S) ->
    {noreply, on_lookup_timeout(Ref, S)};
handle_info(bootstrap, S) ->
    {noreply, on_bootstrap(S)};
handle_info({bootstrap_resolved, Results}, S) ->
    {noreply, on_bootstrap_resolved(Results, S)};
handle_info(tick, S) ->
    {noreply, on_tick(S)};
handle_info({'DOWN', Ref, process, _Pid, _Reason}, #state{resolver_ref = Ref} = S) ->
    {noreply, S#state{resolver_ref = undefined}};
handle_info({'DOWN', _Ref, process, _Pid, _Reason}, S) ->
    {noreply, S};
handle_info(_Other, S) ->
    {noreply, S}.

terminate(_Reason, #state{tick = Tick, sock = Sock, family = Family}) ->
    _ = erlang:cancel_timer(Tick),
    gen_udp:close(Sock),
    %% withdraw only what this process published: a restarted node may
    %% already have published its own port while this one shuts down
    case persistent_term:get(port_key(Family), undefined) of
        {Publisher, _} when Publisher =:= self() -> _ = persistent_term:erase(port_key(Family));
        _ -> ok
    end,
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.

%%-----------------------------------------------------------------------------
%% Datagrams
%%-----------------------------------------------------------------------------

on_datagram(Data, Addr, Port, S) ->
    case edl_bt_krpc:decode_ip(Data) of
        {ok, {response, Tid, Response}, Ip} -> handle_response(Tid, Response, Ip, Addr, Port, S);
        {ok, {error, Tid, _Code, _Msg}, Ip} -> handle_remote_error(Tid, Ip, Addr, Port, S);
        {ok, {query, Tid, Query}, _Ip} -> handle_query(Tid, Query, Addr, Port, S);
        {error, _Reason} -> S
    end.

%% A response counts only for the transaction it names and only from the
%% address the query went to; anything else is spoofed or stale.
handle_response(Tid, Response, Ip, Addr, Port, #state{transactions = Txs} = S) ->
    case maps:find(Tid, Txs) of
        {ok, #{to := To} = Tx} when To =:= {Addr, Port} ->
            _ = erlang:cancel_timer(maps:get(timer, Tx)),
            {Id, Token, Peers, Nodes} = response_parts(Response),
            S1 = learn_ip(Ip, {Addr, Port}, observe(Id, Addr, Port, S#state{transactions = maps:remove(Tid, Txs)})),
            case maps:get(kind, Tx) of
                lookup ->
                    lookup_answer(maps:get(ref, Tx), {Id, Addr, Port}, Token, Peers, Nodes, S1);
                ping_bucket ->
                    %% the oldest entry is alive: the bucket stays full
                    S1#state{candidates = maps:remove(maps:get(bucket, Tx), S1#state.candidates)};
                _ ->
                    S1
            end;
        _ ->
            S
    end.

response_parts({ping, Id}) -> {Id, undefined, [], []};
response_parts({find_node, Id, Nodes}) -> {Id, undefined, [], Nodes};
response_parts({get_peers, Id, Token, Peers, Nodes}) -> {Id, Token, Peers, Nodes}.

%% An error reply still resolves the transaction; its sender proved alive
%% but its ID is not learned.
handle_remote_error(Tid, Ip, Addr, Port, #state{transactions = Txs} = S) ->
    case maps:find(Tid, Txs) of
        {ok, #{to := {Addr, Port}} = Tx} ->
            _ = erlang:cancel_timer(maps:get(timer, Tx)),
            %% an enforcing node's error reply still tells us our address
            S1 = learn_ip(Ip, {Addr, Port}, S#state{transactions = maps:remove(Tid, Txs)}),
            case Tx of
                #{kind := lookup, ref := Ref} ->
                    lookup_failed(Ref, Addr, Port, S1);
                #{kind := ping_bucket, bucket := Bucket} ->
                    %% the oldest entry answered, so it keeps its slot
                    S1#state{candidates = maps:remove(Bucket, S1#state.candidates)};
                _ ->
                    S1
            end;
        _ ->
            S
    end.

%% BEP-42: queries are always serviced; an ID that does not belong to its
%% address only costs the sender its place in the routing table (observe/4
%% decides that; local addresses are exempt).
handle_query(Tid, Query, Addr, Port, #state{id = OwnId} = S) ->
    %% the sender's ID is the second element of every query shape
    case element(2, Query) =/= OwnId of
        true -> answer(Tid, Query, Addr, Port, S);
        false -> S
    end.

answer(Tid, {ping, Id}, Addr, Port, S) ->
    reply({response, Tid, {ping, S#state.id}}, Addr, Port, observe(Id, Addr, Port, S));
answer(Tid, {Method,Id,Target}, Addr, Port, S) ->
    answer(Tid, {Method,Id,Target,[S#state.family]}, Addr, Port, S);
answer(Tid, {Method,Id,Target,Want}, Addr, Port, S) ->
    S1 = observe(Id,Addr,Port,S),
    Nodes = lists:append([contacts(F,Target,Id,S1) || F <- Want]),
    {Current,_} = S1#state.secrets,
    Response = case Method of
        find_node -> {find_node,S1#state.id,Nodes};
        get_peers -> {get_peers,S1#state.id,token(Addr,Current),known_peers(Target,S1),Nodes}
    end,
    reply({response,Tid,Response},Addr,Port,S1,Want);
answer(Tid, {announce_peer, Id, InfoHash, PortN, Token, Implied}, Addr, Port, S) ->
    Announced = case Implied of true -> Port; false -> PortN end,
    case token_valid(Token, Addr, S) andalso is_integer(Announced) andalso Announced > 0 andalso Announced =< 65535 of
        true ->
            S1 = observe(Id, Addr, Port, S),
            reply({response, Tid, {ping, S1#state.id}}, Addr, Port,
                  store_announce(InfoHash, Addr, Announced, S1));
        false ->
            reply({error, Tid, 203, <<"Protocol Error">>}, Addr, Port, S)
    end.

%% Cross-family requests read a bounded snapshot, avoiding a synchronous
%% call between the two socket owners. Each table remains independent.
snapshot_name(inet) -> edl_dht_routes;
snapshot_name(inet6) -> edl_dht_routes6.

contacts(F, Target, Except, #state{family = F, table = T}) ->
    closest_except(T,Target,Except);
contacts(_,_,_,#state{snapshot = undefined}) -> [];
contacts(F,Target,Except,_) ->
    try closest_except(ets:lookup_element(snapshot_name(F),routes,2),Target,Except)
    catch error:badarg -> [] end.

closest_except(T, Target, Except) ->
    [{Id, A, P} || {Id, A, P, _} <- edl_bt_dht_table:closest(T, Target, ?K), Id =/= Except].

%% Replies carry the requestor's address as we see it (BEP-42 `ip`).
reply(Msg,Addr,Port,S) -> reply(Msg,Addr,Port,S,[]).

reply(Msg, Addr, Port, #state{sock = Sock} = S, Want) ->
    case gen_udp:send(Sock, Addr, Port, edl_bt_krpc:encode(Msg, #{ip => {Addr, Port}, want => Want, max_bytes => 1024})) of
        ok ->
            ok;
        {error, Reason} ->
            logger:debug("edl: DHT reply failed (~0p)", [Reason])
    end,
    S.

%%-----------------------------------------------------------------------------
%% Transactions
%%-----------------------------------------------------------------------------

%% Sends Query to Addr:Port under a fresh transaction id and arms its
%% timeout. {error, S} when the transaction table is full or the send
%% failed; nothing is kept in either case.
send_query(Query, Addr, Port, Meta, #state{sock = Sock, transactions = Txs, tx_timeout = TxTimeout} = S)
  when map_size(Txs) < ?MAX_TRANSACTIONS ->
    Tid = new_tid(Txs),
    case gen_udp:send(Sock, Addr, Port, edl_bt_krpc:encode({query, Tid, Query})) of
        ok ->
            Timer = erlang:start_timer(TxTimeout, self(), {tx_timeout, Tid}),
            Tx = Meta#{query => Query, to => {Addr, Port}, timer => Timer, retries => 0},
            {Tid, S#state{transactions = maps:put(Tid, Tx, Txs)}};
        {error, _Reason} ->
            {error, S}
    end;
send_query(_Query, _Addr, _Port, _Meta, S) ->
    {error, S}.

new_tid(Txs) ->
    Tid = crypto:strong_rand_bytes(2),
    case maps:is_key(Tid, Txs) of
        true -> new_tid(Txs);
        false -> Tid
    end.

%% One retry under the same transaction id (BEP-5 transports are lossy);
%% a second silence means the node is gone.
on_tx_timeout(Tid, #state{transactions = Txs, sock = Sock, tx_timeout = TxTimeout} = S) ->
    case maps:take(Tid, Txs) of
        {#{retries := 0, to := {Addr, Port}, query := Query} = Tx, Txs2} ->
            case gen_udp:send(Sock, Addr, Port, edl_bt_krpc:encode({query, Tid, Query})) of
                ok ->
                    Timer = erlang:start_timer(TxTimeout, self(), {tx_timeout, Tid}),
                    S#state{transactions = maps:put(Tid, Tx#{retries => 1, timer => Timer}, Txs2)};
                {error, _Reason} ->
                    tx_failed(Tx, S#state{transactions = Txs2})
            end;
        {Tx, Txs2} ->
            tx_failed(Tx, S#state{transactions = Txs2});
        error ->
            S
    end.

%% A node that never answered a lookup query or a liveness ping leaves the
%% table; an announce that went unanswered proves nothing (the node handed
%% out a token moments earlier). The transaction's owner (a lookup, or a
%% bucket waiting for its oldest entry to be pinged) hears about it.
tx_failed(#{kind := Kind, to := {Addr, Port}} = Tx, S) ->
    S1 = case Tx of
             #{id := Id} when Kind =/= announce, Id =/= undefined ->
                 S#state{table = edl_bt_dht_table:remove(S#state.table, Id)};
             _ ->
                 S
         end,
    case Kind of
        lookup ->
            lookup_failed(maps:get(ref, Tx), Addr, Port, S1);
        ping_bucket ->
            ping_failed(maps:get(bucket, Tx), maps:get(id, Tx), S1);
        _ ->
            S1
    end.

ping(Addr, Port, S) ->
    {_, S2} = send_query({ping, S#state.id}, Addr, Port, #{kind => ping}, S),
    S2.

%%-----------------------------------------------------------------------------
%% Routing table
%%-----------------------------------------------------------------------------

%% A node proved alive from Addr: keep it. A full bucket answers with its
%% oldest entry, which is pinged; the newcomer is held as the bucket's
%% candidate until that ping fails (then it takes the slot) or succeeds.
observe(Id, Addr, Port, #state{id = OwnId, table = T, candidates = Cands} = S) ->
    case Id =/= OwnId andalso Port > 0 andalso compliant(Id, Addr) of
        true ->
            case edl_bt_dht_table:insert(T, {Id, Addr, Port}, now_ms()) of
                {ok, T2} ->
                    S#state{table = T2};
                {full, Oldest, T2} ->
                    Index = edl_bt_dht_table:bucket_index(T2, Id),
                    case maps:is_key(Index, Cands) of
                        true ->
                            S#state{table = T2};
                        false ->
                            {OId, OAddr, OPort, _} = Oldest,
                            case send_query({ping, OwnId}, OAddr, OPort,
                                            #{kind => ping_bucket, bucket => Index, id => OId}, S) of
                                {error, S3} ->
                                    S3#state{table = T2};
                                {_, S3} ->
                                    S3#state{table = T2, candidates = maps:put(Index, {Id, Addr, Port}, Cands)}
                            end
                    end
            end;
        false ->
            S
    end.

ping_failed(Index, OldestId, #state{table = T, candidates = Cands} = S) ->
    T2 = edl_bt_dht_table:remove(T, OldestId),
    case maps:take(Index, Cands) of
        {Candidate, Cands2} ->
            case edl_bt_dht_table:insert(T2, Candidate, now_ms()) of
                {ok, T3} -> S#state{table = T3, candidates = Cands2};
                {full, _Other, T3} -> S#state{table = T3, candidates = Cands2}
            end;
        error ->
            S#state{table = T2}
    end.

compliant(Id, Addr) ->
    edl_bt_dht_id:valid(Id, Addr) orelse edl_bt_dht_id:local(Addr).

%%-----------------------------------------------------------------------------
%% Lookups
%%-----------------------------------------------------------------------------

%% Extra: #{info_hash, client, announce_port} for get_peers.
start_lookup(Kind, Target, Extra, #state{lookups = Lookups, table = T, bootstrap_addrs = Addrs,
                                         lookup_timeout = LookupTimeout} = S) ->
    case map_size(Lookups) < ?MAX_LOOKUPS of
        false ->
            {error, busy};
        true ->
            Ref = make_ref(),
            %% table entries carry a timestamp; the shortlist wants {Id, Addr, Port}
            Known = [{Id, A, P} || {Id, A, P, _} <- edl_bt_dht_table:closest(T, Target, ?CANDIDATES)],
            %% with a thin table the bootstrap routers join the shortlist
            %% as id-less entries, queried first
            Routers = [{undefined, A, P} || {A, P} <- Addrs, not lists:keymember(A, 2, Known)],
            Shortlist = case length(Known) < ?K of
                            true -> lists:sublist(Routers ++ Known, ?CANDIDATES);
                            false -> Known
                        end,
            L = #lookup{ref = Ref, kind = Kind, target = Target,
                        info_hash = maps:get(info_hash, Extra, undefined),
                        client = maps:get(client, Extra, undefined),
                        report = maps:get(report, Extra, undefined),
                        announce_port = maps:get(announce_port, Extra, undefined),
                        shortlist = Shortlist,
                        timer = erlang:start_timer(LookupTimeout, self(), {lookup_timeout, Ref})},
            {ok, Ref, S#state{lookups = maps:put(Ref, L, Lookups)}}
    end.

%% Query the K closest candidates with at most alpha in flight. Only
%% failures bring farther reserves into the search window.
lookup_step(Ref, #state{lookups = Lookups} = S) ->
    case maps:find(Ref, Lookups) of
        error ->
            S;
        {ok, #lookup{shortlist = SL, queried = Q, inflight = N} = L} ->
            Unqueried = [E || {_, A, P} = E <- lists:sublist(SL, ?K), not maps:is_key({A, P}, Q)],
            {Send, _} = take(min(?ALPHA - N, ?QUERY_BUDGET - map_size(Q)), Unqueried),
            case Send =:= [] andalso N =:= 0 of
                true ->
                    finish_lookup(L, S);
                false ->
                    {L2, S2} = lists:foldl(fun(E, {Lx, Sx}) -> send_lookup_query(Lx, E, Sx) end, {L, S}, Send),
                    S3 = S2#state{lookups = maps:put(Ref, L2, S2#state.lookups)},
                    %% sends that failed (transaction table full) left nothing
                    %% in flight and nothing to wait for: step again now
                    case Send =/= [] andalso L2#lookup.inflight =:= 0 of
                        true -> lookup_step(Ref, S3);
                        false -> S3
                    end
            end
    end.

take(0, List) -> {[], List};
take(N, List) when is_integer(N), N > 0 -> safe_take(N, List);
take(_N, List) -> {[], List}.

safe_take(N, List) when N >= length(List) -> {List, []};
safe_take(N, List) -> lists:split(N, List).

send_lookup_query(#lookup{ref = Ref, kind = Kind, target = Target, info_hash = IH} = L,
                  {EntryId, Addr, Port}, #state{id = OwnId} = S) ->
    Query = case Kind of
                find_node -> {find_node, OwnId, Target};
                get_peers -> {get_peers, OwnId, IH}
            end,
    Queried = maps:put({Addr, Port}, true, L#lookup.queried),
    case send_query(Query, Addr, Port, #{kind => lookup, ref => Ref, id => EntryId}, S) of
        {error, S2} ->
            {(drop_candidate(L, Addr, Port))#lookup{queried = Queried}, S2};
        {_, S2} ->
            {L#lookup{queried = Queried, sent = L#lookup.sent + 1, inflight = L#lookup.inflight + 1}, S2}
    end.

drop_candidate(#lookup{shortlist = SL} = L, Addr, Port) ->
    L#lookup{shortlist = [E || {_, A, P} = E <- SL, {A, P} =/= {Addr, Port}]}.

lookup_failed(Ref, Addr, Port, #state{lookups = Lookups} = S) ->
    case maps:find(Ref, Lookups) of
        error -> S;
        {ok, L} ->
            L1 = drop_candidate(L#lookup{inflight = L#lookup.inflight - 1}, Addr, Port),
            lookup_step(Ref, S#state{lookups = Lookups#{Ref := L1}})
    end.

%% Replace the provisional router entry with its actual ID. Otherwise a
%% router with unknown distance permanently outranks every closer referral.

lookup_answer(Ref, {Id, Addr, Port}, Token, Peers, Nodes, #state{lookups = Lookups} = S) ->
    case maps:find(Ref, Lookups) of
        error ->
            S;
        {ok, #lookup{target = Target} = L} ->
            Tokened = case Token of
                          undefined -> L#lookup.tokened;
                          _ -> lists:sublist(lists:usort([{Id, Addr, Port, Token} | L#lookup.tokened]), 2 * ?K)
                      end,
            Remaining = (drop_candidate(L, Addr, Port))#lookup.shortlist,
            Fresh = [Entry || {_, A, P} = Entry <- Nodes, not is_map_key({A, P}, L#lookup.queried)],
            Candidates = case Id =/= S#state.id andalso compliant(Id, Addr) of
                true -> [{Id, Addr, Port} | Remaining];
                false -> Remaining
            end,
            L1 = L#lookup{inflight = L#lookup.inflight - 1,
                          replies = L#lookup.replies + 1,
                          peers = merge_peers(L#lookup.peers, Peers),
                          tokened = Tokened,
                          shortlist = merge_nodes(Candidates, Fresh, Target, S#state.id, Addr, Port)},
            lookup_step(Ref, S#state{lookups = maps:put(Ref, L1, Lookups)})
    end.

merge_peers(Existing, Peers) ->
    Fresh = [P || {_, Pt} = P <- Peers, Pt > 0],
    lists:sublist(lists:usort(Existing ++ Fresh), ?MAX_PEERS_PER_HASH).

%% Untrusted node lists: our own ID, the responder, dead ports and IDs
%% that do not belong to their address (BEP-42) are dropped; only the
%% closest distinct addresses to the target survive.
merge_nodes(Shortlist, Nodes, Target, OwnId, FromAddr, FromPort) ->
    Fresh = [{Id, A, P} || {Id, A, P} <- Nodes, Id =/= OwnId, P > 0,
                           tuple_size(A) =:= tuple_size(FromAddr),
                           {A, P} =/= {FromAddr, FromPort}, compliant(Id, A)],
    Sorted = lists:sort([{distance(Id, Target), Id, A, P} || {Id, A, P} <- Shortlist ++ Fresh]),
    [E || E <- uniq_addrs(Sorted, #{}, ?CANDIDATES)].

distance(undefined, _Target) -> -1;
distance(Id, Target) -> edl_bt_krpc:distance(Id, Target).

uniq_addrs([], _Seen, _K) -> [];
uniq_addrs(_Sorted, _Seen, 0) -> [];
uniq_addrs([{_, Id, A, P} | Rest], Seen, K) ->
    case maps:is_key({A, P}, Seen) of
        true -> uniq_addrs(Rest, Seen, K);
        false -> [{Id, A, P} | uniq_addrs(Rest, maps:put({A, P}, true, Seen), K - 1)]
    end.

on_lookup_timeout(Ref, #state{lookups = Lookups} = S) ->
    case maps:take(Ref, Lookups) of
        {L, Lookups2} -> finish_lookup(L, S#state{lookups = Lookups2});
        error -> S
    end.

finish_lookup(#lookup{ref = Ref, timer = Timer, client = Client, info_hash = IH,
                      peers = Peers, tokened = Tokened, announce_port = Port,
                      report = Tag, sent = Sent, replies = Replies}, S) ->
    _ = erlang:cancel_timer(Timer),
    case Client of
        undefined -> ok;
        _ when is_reference(Tag) ->
            Client ! {dht_report,Tag,IH,Peers,Sent,Replies,edl_bt_dht_table:size(S#state.table),false};
        _ -> Client ! {dht_peers, IH, Peers}
    end,
    S1 = S#state{lookups = maps:remove(Ref, S#state.lookups)},
    case Port of
        undefined ->
            S1;
        _ ->
            %% announce to the K closest nodes that handed out a token
            Closest = lists:sublist(lists:keysort(1, [{edl_bt_krpc:distance(Id, IH), {Id, A, P, Token}}
                                                     || {Id, A, P, Token} <- Tokened]), ?K),
            lists:foldl(fun({_, {Id, A, P, Token}}, Acc) ->
                                {_, Acc2} = send_query({announce_peer, S1#state.id, IH, Port, Token, false}, A, P,
                                                       #{kind => announce, id => Id}, Acc),
                                Acc2
                        end, S1, Closest)
    end.

%%-----------------------------------------------------------------------------
%% External address (BEP-42 `ip`)
%%-----------------------------------------------------------------------------

%% Responders name our address as they see it; a single node is not to be
%% trusted, so the address is adopted once IP_VOTES distinct responders
%% agree, and a local address (seen by a LAN peer) is never adopted.
learn_ip(undefined, _Responder, S) ->
    S;
learn_ip({Ip, _}, Responder, #state{ip_votes = Votes, id_ip = IdIp} = S) ->
    case not member_ip(Ip,S#state.family) orelse edl_bt_dht_id:local(Ip) orelse Ip =:= IdIp of
        true ->
            S;
        false ->
            Before = maps:get(Ip, Votes, #{}),
            Voters = Before#{Responder => true},
            S1 = S#state{ip_votes = Votes#{Ip => Voters}},
            case map_size(Voters) >= ?IP_VOTES andalso cooldown_over(S1) of
                true -> adopt_ip(Ip, S1);
                false -> S1
            end
    end.

cooldown_over(#state{id_changed = undefined}) ->
    true;
cooldown_over(#state{id_changed = At}) ->
    now_ms() - At >= ?ID_CHANGE_COOLDOWN.

%% A new external address means a new node ID, persisted for the next start;
%% the known nodes stay, re-filed under the new ID's buckets.
adopt_ip(Ip, #state{table = T, state_dir = StateDir} = S) ->
    {Id, Ip} = create_id(id_file(StateDir,S#state.family), Ip),
    logger:info("edl: DHT node ID regenerated for a newly confirmed external address", []),
    T2 = lists:foldl(fun({Nid, A, P}, Acc) ->
                             case edl_bt_dht_table:insert(Acc, {Nid, A, P}, now_ms()) of
                                 {ok, A2} -> A2;
                                 {full, _, A2} -> A2
                             end
                     end, edl_bt_dht_table:new(Id), edl_bt_dht_table:entries(T)),
    S#state{id = Id, id_ip = Ip, table = T2, ip_votes = #{}, id_changed = now_ms()}.

%%-----------------------------------------------------------------------------
%% Tokens and the announce store
%%-----------------------------------------------------------------------------

token(Addr, Secret) ->
    binary:part(crypto:hash(sha, [Secret, ip_bytes(Addr)]), 0, 8).

ip_bytes({A, B, C, D}) -> <<A, B, C, D>>;
ip_bytes({A,B,C,D,E,F,G,H}) -> <<A:16,B:16,C:16,D:16,E:16,F:16,G:16,H:16>>.

token_valid(Token, Addr, #state{secrets = {Current, Previous}}) ->
    Token =:= token(Addr, Current) orelse Token =:= token(Addr, Previous).

secret() ->
    crypto:strong_rand_bytes(16).

store_announce(InfoHash, Addr, Port, #state{announces = A} = S)
  when map_size(A) < ?MAX_HASHES; is_map_key(InfoHash, A) ->
    Peers = maps:get(InfoHash, A, #{}),
    case map_size(Peers) < ?MAX_PEERS_PER_HASH orelse is_map_key({Addr, Port}, Peers) of
        true ->
            Peers2 = maps:put({Addr, Port}, now_ms() + ?PEER_TTL, Peers),
            S#state{announces = maps:put(InfoHash, Peers2, A)};
        false ->
            S
    end;
store_announce(_InfoHash, _Addr, _Port, S) ->
    S.

%% Our torrents' connected peers come first, then the announced ones that
%% are not among them (the list is capped, so order decides who is named).
known_peers(InfoHash, #state{serving = Serving, announces = A}) ->
    Now = now_ms(),
    Announced = [P || {P, Expires} <- maps:to_list(maps:get(InfoHash, A, #{})), Expires > Now],
    Live = maps:get(InfoHash, Serving, []),
    lists:sublist(Live ++ [P || P <- lists:usort(Announced), not lists:member(P, Live)], ?MAX_REPLY_PEERS).

expire_announces(A, Now) ->
    Pruned = maps:map(fun(_IH, Peers) ->
                              maps:filter(fun(_Peer, Expires) -> Expires > Now end, Peers)
                      end, A),
    maps:filter(fun(_IH, Peers) -> map_size(Peers) > 0 end, Pruned).

%%-----------------------------------------------------------------------------
%% Bootstrap and periodic maintenance
%%-----------------------------------------------------------------------------

%% Bootstrap routers are hostnames: resolving them blocks on the resolver,
%% so it runs in a monitored worker. Address literals are pinged at once;
%% a find_node for our own ID then spreads us through the neighbourhood.
on_bootstrap(#state{bootstrap = Bootstrap, bootstrap_addrs = Addrs0, resolver_ref = Resolver} = S) ->
    S1 = S#state{last_bootstrap = now_ms()},
    Hosts = [H || {H, _} <- Bootstrap, is_binary(H)],
    S2 = case Hosts =:= [] orelse Resolver =/= undefined of
             true ->
                 S1;
             false ->
                 Parent = self(),
                 Family = S#state.family,
                 {_Pid, ResolverRef} = erlang:spawn_monitor(fun() ->
                                                                Parent ! {bootstrap_resolved,
                                                                          [{H, resolve(H, Family)} || H <- Hosts]}
                                                            end),
                 S1#state{resolver_ref = ResolverRef}
         end,
    S3 = lists:foldl(fun({A, P}, Acc) -> ping(A, P, Acc) end, S2, Addrs0),
    bootstrap_lookup(S3).

bootstrap_lookup(S3) ->
    case start_lookup(find_node, S3#state.id, #{}, S3) of
        {ok, Ref, S4} -> lookup_step(Ref, S4);
        {error, busy} -> S3
    end.

resolve(Host, Family) ->
    Name = binary_to_list(Host),
    case inet:parse_address(Name) of
        {ok, IP} ->
            case member_ip(IP, Family) of
                true -> {ok, IP};
                false -> {error, wrong_family}
            end;
        _ -> inet:getaddr(Name, Family)
    end.

on_bootstrap_resolved(Results, #state{resolver_ref = Ref, bootstrap = Bootstrap} = S) ->
    _ = erlang:demonitor(Ref, [flush]),
    {Found, S1} =
        lists:foldl(fun({Host, {ok, Addr}}, {Acc, AccS}) when is_tuple(Addr) ->
                            Port = case lists:keyfind(Host, 1, Bootstrap) of
                                       {_, P} -> P;
                                       false -> 6881
                                   end,
                            {[{Addr, Port} | Acc], ping(Addr, Port, AccS)};
                       (_, Acc) ->
                            Acc
                    end, {[], S#state{resolver_ref = undefined}}, Results),
    Previous = S1#state.bootstrap_addrs,
    Resolved = lists:usort(Found),
    S2 = S1#state{bootstrap_addrs = lists:sublist(lists:usort(Resolved ++ Previous), ?CANDIDATES)},
    %% Cold-start DNS completes after the initial (often empty) find_node.
    %% A ping alone cannot supply the router's closer contacts.
    case Resolved -- Previous of
        [] -> S2;
        _ -> bootstrap_lookup(S2)
    end.

%% Periodic maintenance: rotate the token secret (the previous one stays
%% valid), expire announced peers, refresh one idle bucket and re-bootstrap
%% when the table is thin.
on_tick(S) ->
    case S#state.snapshot of
        undefined -> ok;
        T -> ets:insert(T,{routes,S#state.table})
    end,
    Now = now_ms(),
    S1 = S#state{tick = erlang:send_after(?TICK_INTERVAL, self(), tick)},
    S2 = case Now - S1#state.secret_rotated >= ?SECRET_ROTATE of
             true ->
                 {Current, _} = S1#state.secrets,
                 S1#state{secrets = {secret(), Current}, secret_rotated = Now};
             false ->
                 S1
         end,
    S3 = S2#state{announces = expire_announces(S2#state.announces, Now)},
    S4 = refresh_stale_bucket(S3, Now),
    case edl_bt_dht_table:size(S4#state.table) < ?K andalso Now - S4#state.last_bootstrap >= ?BOOTSTRAP_INTERVAL of
        true -> self() ! bootstrap;
        false -> ok
    end,
    S4.

%% One bucket idle for 15 minutes is refreshed per tick (BEP-5): a
%% find_node for a random ID inside the bucket's range.
refresh_stale_bucket(#state{table = T, id = OwnId, refreshed = Refreshed} = S, Now) ->
    %% monotonic time may be negative on a fresh VM: "never refreshed" is the
    %% absence of the key, not a zero timestamp
    Stale = [I || I <- edl_bt_dht_table:stale(T, Now - ?REFRESH_INTERVAL),
                  not maps:is_key(I, Refreshed)
                      orelse Now - maps:get(I, Refreshed) >= ?REFRESH_INTERVAL],
    case Stale of
        [] ->
            S;
        [Index | _] ->
            S1 = case start_lookup(find_node, random_in_bucket(OwnId, Index), #{}, S) of
                     {ok, Ref, Sx} -> lookup_step(Ref, Sx);
                     {error, busy} -> S
                 end,
            S1#state{refreshed = maps:put(Index, Now, Refreshed)}
    end.

%% Our ID's first Index bits, the next bit flipped, the rest random.
random_in_bucket(OwnId, Index) ->
    <<Keep:Index, Bit:1, _/bitstring>> = OwnId,
    <<_:Index/bits, _:1, Rest/bits>> = crypto:strong_rand_bytes(20),
    <<Keep:Index, (1 - Bit):1, Rest/bits>>.

build_status(#state{id = Id, id_ip = IdIp, port = Port, table = T, transactions = Txs, lookups = Lookups,
                    announces = A, serving = Serving, bootstrap_addrs = Addrs}) ->
    #{id => edl_hex:encode(Id),
      external_ip => IdIp,
      port => Port,
      nodes => edl_bt_dht_table:size(T),
      node_ids => lists:sort([edl_hex:encode(Nid) || {Nid, _, _, _} <- edl_bt_dht_table:closest(T, Id, 160 * ?K)]),
      transactions => map_size(Txs),
      lookups => map_size(Lookups),
      announced => maps:map(fun(_IH, Peers) -> map_size(Peers) end, A),
      serving => lists:sort(maps:keys(Serving)),
      bootstrap => Addrs}.

now_ms() ->
    erlang:monotonic_time(millisecond).
