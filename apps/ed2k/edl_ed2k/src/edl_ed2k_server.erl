%% eD2k server link: keeps one TCP connection to an eD2k server from the
%% configured list, logs in, tracks the assigned client ID, publishes the
%% wanted files and asks for their sources, and feeds deduplicated found
%% sources to subscribers.
%%
%% A rejected or dead server rotates to the next configured entry with
%% exponential backoff (reset after a successful login); every close, send
%% failure and protocol error lands back in the disconnected state, and bad
%% server data closes the connection instead of crashing the process, so a
%% server going down never affects a download.
%%
%% Reference (aMule master, 2026-12-29):
%%   ServerConnect.cpp    LOGINREQUEST: client hash, id 0, port, four tags
%%                        (CT_NAME, CT_VERSION = 0x3C from ClientVersion.h,
%%                        CT_SERVER_FLAGS, CT_EMULE_VERSION); an empty
%%                        OFFERFILES (count 0) is the keepalive
%%   SharedFileList.cpp   OFFERFILES publishes files; offered-file entries
%%                        from KnownFile.cpp: hash, id, port, filename,
%%                        filesize (+ filesize-high for >4 GiB); an
%%                        incomplete file may use the 0xFCFCFCFC/0xFCFC
%%                        marker when the server advertises compression
%%   ServerSocket.cpp     IDCHANGE: id, optional TCP flags, optional aux port
%%   NetworkFunctions.h   IsLowID: id < 0x01000000 (16777216)
%%
%% The client hash is persisted in <state_dir>/ed2k.hash (16 raw bytes) so
%% the server sees the same user across restarts.
%%
%% Wanted files (`want/2,3`) are offered and their sources asked right after
%% login and again every ask_interval_ms; subscribers receive
%%   {ed2k_sources, Hash, [{Id, Port}]}   newly found, deduplicated sources
%%   {ed2k_callback_requested, Ip, Port}  Ip is the 4 wire bytes
-module(edl_ed2k_server).
-behaviour(gen_server).

-include_lib("edl_ed2k_core/include/edl_ed2k_wire.hrl").

-export([client_hash/2, start_link/0, start_link/1,
         want/3, want/4,
         unwant/2,
         subscribe/2, unsubscribe/2,
         request_callback/2,
         sources/2,
         status/0, status/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

%% Client software byte for CT_EMULE_VERSION: SO_COMPAT_UNK << 24 with a
%% version built as aMule's make_full_ed2k_version(0, 1, 0) = 0x400
%% (OtherFunctions.h: (major << 17) | (minor << 10) | (update << 7)).
-define(EDL_CLIENT_VERSION, ((16#FF bsl 24) bor (1 bsl 10))).
-define(EDONKEY_VERSION, 16#3C).
-define(LOW_ID_LIMIT, 16#01000000).
-define(FILE_INCOMPLETE_ID, 16#FCFCFCFC).
-define(FILE_INCOMPLETE_PORT, 16#FCFC).

-define(MAX_SUBSCRIBERS, 256).
-define(MAX_SUBSCRIBER_QUEUE, 1000).
-define(MAX_WANTED, 256).
-define(MAX_NAME, 1024).
-define(MAX_FILE_SIZE, 16#FFFFFFFFFFFFFFFF).

-define(DEFAULT_BACKOFF_MS, 1000).
-define(DEFAULT_BACKOFF_MAX_MS, 60000).
-define(DEFAULT_CONNECT_TIMEOUT_MS, 5000).
-define(DEFAULT_SEND_TIMEOUT_MS, 5000).
-define(DEFAULT_LOGIN_TIMEOUT_MS, 10000).
-define(DEFAULT_KEEPALIVE_MS, 60000).
-define(DEFAULT_ASK_INTERVAL_MS, 600000).
-define(DEFAULT_OFFER_INTERVAL_MS, 600000).
-define(DEFAULT_TICK_MS, 1000).
-define(DEFAULT_MAX_SOURCES, 500).

-record(state, {
    obfuscate = false,
    stream = plain,
    callbacks = #{},
    returning = #{},
    share = undefined,
    servers :: [{term(), inet:port_number()}],
    next_index = 0 :: non_neg_integer(),
    current = undefined :: {term(), inet:port_number()} | undefined,
    sock = undefined :: gen_tcp:socket() | undefined,
    phase = disconnected :: disconnected | connecting | waiting_login | connected,
    buffer = <<>> :: binary(),
    client_id = undefined :: non_neg_integer() | undefined,
    server_flags = undefined :: non_neg_integer() | undefined,
    server_users = undefined :: non_neg_integer() | undefined,
    server_files = undefined :: non_neg_integer() | undefined,
    last_error = undefined :: term(),
    attempts = 0 :: non_neg_integer(),
    client_hash :: binary(),
    port :: inet:port_number(),
    nickname :: binary(),
    state_dir :: binary(),
    backoff_ms :: pos_integer(),
    backoff_max_ms :: pos_integer(),
    connect_timeout_ms :: pos_integer(),
    send_timeout_ms :: pos_integer(),
    login_timeout_ms :: pos_integer(),
    keepalive_ms :: pos_integer(),
    ask_interval_ms :: pos_integer(),
    offer_interval_ms :: pos_integer(),
    tick_ms :: pos_integer(),
    tick_ref = undefined :: reference() | undefined,
    login_ref = undefined :: reference() | undefined,
    connect_ref = undefined :: reference() | undefined,
    last_send = 0 :: integer(),
    last_offer = 0 :: integer(),
    %% hash => #{size := non_neg_integer(), name := binary(),
    %%           last_ask := integer() | undefined, sources := #{{Id, Port} => true}}
    wanted = #{} :: map(),
    subscribers = #{} :: #{pid() => reference()},
    max_sources_per_file :: pos_integer()
}).

%%-----------------------------------------------------------------------------
%% API
%%-----------------------------------------------------------------------------

-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    start_link(#{}).

%% Opts: #{name => atom() | undefined (default edl_ed2k_server),
%%         servers => [{Host, Port}], port => 0..65535 (advertised TCP port),
%%         nickname => binary(), client_hash => binary(16),
%%         state_dir => binary(),
%%         backoff_ms, backoff_max_ms, connect_timeout_ms, send_timeout_ms, login_timeout_ms,
%%         keepalive_ms, ask_interval_ms, offer_interval_ms, tick_ms,
%%         max_sources_per_file}. Unset keys fall back to the edl_ed2k /
%%         edl_engine application environment, then to the defaults above.
-spec start_link(map()) -> {ok, pid()} | {error, term()}.
start_link(Opts) when is_map(Opts) ->
    case maps:get(name, Opts, edl_ed2k_server) of
        undefined -> gen_server:start_link(?MODULE, Opts, []);
        Name -> gen_server:start_link({local, Name}, ?MODULE, Opts, [])
    end.

-spec want(gen_server:server_ref(), binary(), non_neg_integer()) -> ok | {error, term()}.
want(Server, Hash, Size) ->
    want(Server, Hash, Size, hex_name(Hash)).

-spec want(gen_server:server_ref(), binary(), non_neg_integer(), binary()) -> ok | {error, term()}.
want(Server, Hash, Size, Name) ->
    gen_server:call(Server, {want, Hash, Size, Name}).

-spec unwant(gen_server:server_ref(), binary()) -> ok.
unwant(Server, Hash) ->
    gen_server:call(Server, {unwant, Hash}).

%% A subscriber pid receives {ed2k_sources, Hash, Sources} and
%% {ed2k_callback_requested, Ip, Port} messages.
-spec subscribe(gen_server:server_ref(), pid()) -> ok | {error, term()}.
subscribe(Server, Pid) ->
    gen_server:call(Server, {subscribe, Pid}).

-spec unsubscribe(gen_server:server_ref(), pid()) -> ok.
unsubscribe(Server, Pid) ->
    gen_server:call(Server, {unsubscribe, Pid}).

%% Ask the server for a callback to a low-ID client (OP_CALLBACKREQUEST).
-spec request_callback(gen_server:server_ref(), non_neg_integer()) -> ok | {error, term()}.
request_callback(Server, Id) ->
    gen_server:call(Server, {request_callback, Id}).

-spec sources(gen_server:server_ref(), binary()) ->
          {ok, [{non_neg_integer(), inet:port_number()}]} | {error, not_wanted}.
sources(Server, Hash) ->
    gen_server:call(Server, {sources, Hash}).

-spec status() -> map().
status() ->
    gen_server:call(edl_ed2k_server, status).

-spec status(gen_server:server_ref()) -> map().
status(Server) ->
    gen_server:call(Server, status).

hex_name(Hash) when is_binary(Hash), byte_size(Hash) =:= 16 ->
    edl_hex:encode(Hash);
hex_name(_) ->
    <<"">>.

%%-----------------------------------------------------------------------------
%% gen_server
%%-----------------------------------------------------------------------------

init(Opts) ->
    process_flag(trap_exit, true),
    Servers = normalize_servers(opt(servers, Opts, edl_ed2k, servers, [])),
    StateDir = iolist_to_binary(opt(state_dir, Opts, edl_engine, state_dir, <<"./state">>)),
    case init_config(Opts, StateDir) of
        {error, Reason} ->
            {stop, Reason};
        {ok, Port, Nickname, ClientHash} ->
            init_state(Opts, Servers, StateDir, Port, Nickname, ClientHash)
    end.

init_config(Opts, StateDir) ->
    Port = opt(port, Opts, edl_ed2k, listen_port, 4662),
    case {valid_port(Port),
          to_binary(opt(nickname, Opts, edl_ed2k, nickname, <<"edl">>))} of
        {true, {ok, Nick}} ->
            %% only touch (or create) the client hash once the cheap options pass
            case client_hash(Opts, StateDir) of
                {ok, Hash} -> {ok, Port, Nick, Hash};
                {error, _} = E -> E
            end;
        {false, _} ->
            {error, bad_port};
        {true, {error, _} = E} ->
            E
    end.

init_state(Opts, Servers, StateDir, Port, Nickname, ClientHash) ->
    S = #state{
        servers = Servers,
        obfuscate = opt(server_obfuscation, Opts, edl_ed2k, server_obfuscation, false),
        share = maps:get(share,Opts,whereis(edl_ed2k_share)),
        client_hash = ClientHash,
        state_dir = StateDir,
        port = Port,
        nickname = Nickname,
        backoff_ms = opt(backoff_ms, Opts, edl_ed2k, backoff_ms, ?DEFAULT_BACKOFF_MS),
        backoff_max_ms = opt(backoff_max_ms, Opts, edl_ed2k, backoff_max_ms, ?DEFAULT_BACKOFF_MAX_MS),
        connect_timeout_ms = opt(connect_timeout_ms, Opts, edl_ed2k, connect_timeout_ms,
                                 ?DEFAULT_CONNECT_TIMEOUT_MS),
        send_timeout_ms = opt(send_timeout_ms, Opts, edl_ed2k, send_timeout_ms,
                              ?DEFAULT_SEND_TIMEOUT_MS),
        login_timeout_ms = opt(login_timeout_ms, Opts, edl_ed2k, login_timeout_ms,
                               ?DEFAULT_LOGIN_TIMEOUT_MS),
        keepalive_ms = opt(keepalive_ms, Opts, edl_ed2k, keepalive_ms, ?DEFAULT_KEEPALIVE_MS),
        ask_interval_ms = opt(ask_interval_ms, Opts, edl_ed2k, ask_interval_ms,
                              ?DEFAULT_ASK_INTERVAL_MS),
        offer_interval_ms = opt(offer_interval_ms, Opts, edl_ed2k, offer_interval_ms,
                                ?DEFAULT_OFFER_INTERVAL_MS),
        tick_ms = opt(tick_ms, Opts, edl_ed2k, tick_ms, ?DEFAULT_TICK_MS),
        max_sources_per_file = opt(max_sources_per_file, Opts, edl_ed2k, max_sources_per_file,
                                   ?DEFAULT_MAX_SOURCES)
    },
    case Servers of
        [] -> {ok, S};
        _ -> self() ! connect, {ok, S}
    end.

handle_call({want, Hash, Size, Name}, _From, S)
  when byte_size(Hash) =:= 16, is_integer(Size), Size >= 0, Size =< ?MAX_FILE_SIZE,
       is_binary(Name), byte_size(Name) >= 1, byte_size(Name) =< ?MAX_NAME ->
    Wanted = S#state.wanted,
    case maps:find(Hash, Wanted) of
        {ok, Info} ->
            Info1 = Info#{size => Size, name => Name, last_ask => undefined},
            S1 = S#state{wanted = Wanted#{Hash => Info1}},
            S2 = case S1#state.phase of
                     connected ->
                         S3 = send_offers(S1),
                         maybe_ask(Hash, Info1, now_ms(), S3);
                     _ ->
                         S1
                 end,
            {reply, ok, S2};
        error when map_size(Wanted) >= ?MAX_WANTED ->
            {reply, {error, too_many}, S};
        error ->
            Info = #{size => Size, name => Name, last_ask => undefined, sources => #{}},
            S1 = S#state{wanted = Wanted#{Hash => Info}},
            S2 = case S1#state.phase of
                     connected ->
                         S3 = send_offers(S1),
                         maybe_ask(Hash, Info, now_ms(), S3);
                     _ ->
                         S1
                 end,
            {reply, ok, S2}
    end;
handle_call({want, _, _, _}, _From, S) ->
    {reply, {error, badarg}, S};
handle_call({unwant, Hash}, _From, S) when is_binary(Hash) ->
    case maps:is_key(Hash, S#state.wanted) of
        false ->
            {reply, ok, S};
        true ->
            S1 = S#state{wanted = maps:remove(Hash, S#state.wanted)},
            S2 = case S1#state.phase of
                     connected -> send_offers(S1);
                     _ -> S1
                 end,
            {reply, ok, S2}
    end;
handle_call({subscribe, Pid}, _From, S) when is_pid(Pid), node(Pid) =:= node() ->
    Subscribers = S#state.subscribers,
    case maps:is_key(Pid, Subscribers) of
        true ->
            {reply, ok, S};
        false when map_size(Subscribers) >= ?MAX_SUBSCRIBERS ->
            {reply, {error, too_many}, S};
        false ->
            Ref = erlang:monitor(process, Pid),
            {reply, ok, S#state{subscribers = Subscribers#{Pid => Ref}}}
    end;
handle_call({subscribe, _Pid}, _From, S) ->
    {reply, {error, badarg}, S};
handle_call({unsubscribe, Pid}, _From, S) when is_pid(Pid) ->
    Subscribers = S#state.subscribers,
    case maps:take(Pid, Subscribers) of
        {Ref, Rest} ->
            erlang:demonitor(Ref, [flush]),
            {reply, ok, S#state{subscribers = Rest}};
        error ->
            {reply, ok, S}
    end;
handle_call({request_callback, Id}, _From, S)
  when is_integer(Id), Id >= 0, Id =< 16#FFFFFFFF ->
    case S#state.phase of
        connected -> {reply, ok, send(S, {callback_request, Id})};
        _ -> {reply, {error, not_connected}, S}
    end;
handle_call({request_callback, _}, _From, S) ->
    {reply, {error, badarg}, S};
handle_call({sources, Hash}, _From, S) when is_binary(Hash) ->
    case maps:find(Hash, S#state.wanted) of
        {ok, #{sources := Seen}} -> {reply, {ok, maps:keys(Seen)}, S};
        error -> {reply, {error, not_wanted}, S}
    end;
handle_call(greeting,_,S) ->
    {reply,greeting(S),S};
handle_call({claim,Id,Port,Endpoint},_,#state{callbacks = Pending} = S) ->
    Now = now_ms(),
    case {greeting(S),maps:find(Id,Pending)} of
        {{Local,Endpoint},{ok,{Owner,Hash,Port,Until}}}
          when Local >= ?LOW_ID_LIMIT,Until>Now,is_map_key(Owner,S#state.subscribers) ->
            {reply,{ok,Owner,Hash},S#state{callbacks = maps:remove(Id,Pending)}};
        _ -> {reply,none,S}
    end;
handle_call(status, _From, S) ->
    {reply, build_status(S), S};
handle_call(_Request, _From, S) ->
    {reply, {error, unknown_call}, S}.

%% OP_CALLBACKREQUEST carries only the remote low ID. Bind a single
%% outstanding request to this login, its subscriber and source port.
handle_cast({callback,Owner,Hash,Id,Port},
            #state{phase = connected,client_id = Local,callbacks = Pending} = S)
  when is_integer(Local),Local >= ?LOW_ID_LIMIT,Id>0,Id < ?LOW_ID_LIMIT,
       Port>0,Port=<65535,is_map_key(Owner,S#state.subscribers),is_map_key(Hash,S#state.wanted) ->
    Now = now_ms(),
    Live = maps:filter(fun(_,{P,_,_,Until}) ->
        Until > Now andalso maps:is_key(P,S#state.subscribers)
    end,Pending),
    case map_size(Live)<32 andalso not maps:is_key(Id,Live) of
        true ->
            New = Live#{Id => {Owner,Hash,Port,Now+30000}},
            {noreply,send(S#state{callbacks = New},{callback_request,Id})};
        false -> {noreply,S#state{callbacks = Live}}
    end;
handle_cast(_Msg, S) ->
    {noreply, S}.

%% --- connection management ---------------------------------------------------

handle_info(connect, S = #state{phase = disconnected, servers = Servers}) when Servers =/= [] ->
    Count = length(Servers),
    {Host, Port} = lists:nth((S#state.next_index rem Count) + 1, Servers),
    NextIndex = (S#state.next_index + 1) rem Count,
    Self = self(),
    Ref = make_ref(),
    Opts = [binary, {active, false}, {packet, raw}, {nodelay, true},
            {send_timeout, S#state.send_timeout_ms}, {send_timeout_close, true}],
    Timeout = S#state.connect_timeout_ms,
    Obfuscate = S#state.obfuscate,
    End = now_ms()+Timeout,
    %% connecting in a helper process keeps the link responsive to status
    %% and want calls while a slow server is being dialled
    _ = spawn(fun() ->
                      Result = try gen_tcp:connect(host_arg(Host), Port, Opts, Timeout) of
                                   {ok, Sock} ->
                                       handover(Self,Sock,Obfuscate,End-now_ms());
                                   {error, R} ->
                                       {failed, R}
                               catch
                                   _:R -> {failed, R}
                               end,
                      case Result of
                          {connected, Sock1, C, Prefix} -> Self ! {connected, Ref, Sock1, C, Prefix};
                          {failed, R1} -> Self ! {connect_failed, Ref, R1}
                      end
              end),
    %% the helper is unlinked: a safety timer keeps a hung connect (e.g. slow
    %% name resolution) from freezing the link in the connecting phase
    erlang:send_after(Timeout + 1000, self(), {connect_timeout, Ref}),
    {noreply, S#state{current = {Host, Port}, next_index = NextIndex,
                      phase = connecting, connect_ref = Ref}};
handle_info(connect, S) ->
    {noreply, S};
handle_info({connect_timeout, Ref}, S = #state{phase = connecting, connect_ref = Ref}) ->
    {noreply, fail(S#state{connect_ref = undefined}, {connect, timeout})};
handle_info({connect_timeout, _}, S) ->
    {noreply, S};
handle_info({connected, Ref, Sock, Stream, Prefix}, S = #state{phase = connecting, connect_ref = Ref}) ->
    case inet:setopts(Sock, [{active, once}]) of
        ok ->
            LoginRef = make_ref(),
            erlang:send_after(S#state.login_timeout_ms, self(), {login_timeout, Sock, LoginRef}),
            S1 = S#state{sock = Sock, phase = waiting_login, buffer = <<>>,
                         connect_ref = undefined, login_ref = LoginRef, last_error = undefined},
            {noreply, send_login(S1#state{stream = Stream},Prefix)};
        {error, Reason} ->
            close_sock(Sock),
            {noreply, fail(S#state{connect_ref = undefined}, {setopts, Reason})}
    end;
handle_info({connected, _Ref, Sock, _, _}, S) ->
    %% a late result from an abandoned attempt: never leak its socket
    close_sock(Sock),
    {noreply, S};
handle_info({connect_failed, Ref, Reason}, S = #state{phase = connecting, connect_ref = Ref}) ->
    {noreply, fail(S#state{connect_ref = undefined}, {connect, Reason})};
handle_info({connect_failed, _Ref, _Reason}, S) ->
    {noreply, S};
handle_info({login_timeout, Sock, Ref}, S = #state{sock = Sock, login_ref = Ref,
                                                   phase = waiting_login}) ->
    {noreply, fail(S, login_timeout)};
handle_info({login_timeout, _, _}, S) ->
    {noreply, S};
handle_info({tcp, Sock, Data}, S = #state{sock = Sock}) ->
    Clear = edl_ed2k_obfuscation:receive_data(S#state.stream,Data),
    S1 = drain(S#state{buffer = <<(S#state.buffer)/binary, Clear/binary>>}),
    case S1#state.sock of
        Sock ->
            _ = inet:setopts(Sock, [{active, once}]),
            {noreply, S1};
        _ ->
            {noreply, S1}
    end;
handle_info({tcp_closed, Sock}, S = #state{sock = Sock}) ->
    {noreply, fail(S, tcp_closed)};
handle_info({tcp_error, Sock, Reason}, S = #state{sock = Sock}) ->
    {noreply, fail(S, {tcp_error, Reason})};
handle_info({tick, Ref}, S = #state{tick_ref = Ref, phase = connected}) ->
    S1 = tick(S#state{tick_ref = undefined}),
    {noreply, start_tick(S1)};
handle_info({tick, _}, S) ->
    {noreply, S};
handle_info({'DOWN',Ref,process,_,_},#state{returning = R} = S) when is_map_key(Ref,R) ->
    {noreply,S#state{returning = maps:remove(Ref,R)}};
handle_info({'DOWN', Ref, process, Pid, _Reason}, S) ->
    Subscribers = S#state.subscribers,
    case maps:find(Pid, Subscribers) of
        {ok, Ref} -> {noreply, S#state{subscribers = maps:remove(Pid, Subscribers)}};
        _ -> {noreply, S}
    end;
handle_info(_Info, S) ->
    {noreply, S}.

terminate(_Reason, S) ->
    close_sock(S#state.sock),
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.

%% --- sending -----------------------------------------------------------------

send(S = #state{sock = undefined}, _Msg) ->
    S;
send(S, Msg) ->
    send(S,Msg,<<>>).

handover(Owner,Sock,Obfuscate,Timeout) ->
    case edl_ed2k_obfuscation:server(Obfuscate,Sock,Timeout) of
        {ok,C,Prefix} ->
            case gen_tcp:controlling_process(Sock,Owner) of
                ok -> {connected,Sock,C,Prefix};
                {error,R} -> close_sock(Sock), {failed,{controlling_process,R}}
            end;
        {error,R} -> close_sock(Sock), {failed,R}
    end.

send(S = #state{sock = Sock,stream = Stream}, Msg, Prefix) ->
    Frame = edl_ed2k_wire:encode(Msg),
    case gen_tcp:send(Sock,[Prefix,edl_ed2k_obfuscation:send(Stream,Frame)]) of
        ok -> S#state{last_send = now_ms()};
        {error, Reason} -> fail(S, {send, Reason})
    end.

send_login(S = #state{client_hash = Hash, port = Port, nickname = Nick}, Prefix) ->
    Tags = [{?CT_NAME, {str, Nick}},
            {?CT_VERSION, {u32, ?EDONKEY_VERSION}},
            {?CT_SERVER_FLAGS, {u32, client_flags()}},
            {?CT_EMULE_VERSION, {u32, ?EDL_CLIENT_VERSION}}],
    send(S, {login_request, Hash, Port, Tags},Prefix).

%% What we tell the server we can do: zlib frames, new tags, UTF-8 names and
%% large files. Server transport is negotiated before login.
client_flags() ->
    ?SRVCAP_ZLIB bor ?SRVCAP_NEWTAGS bor ?SRVCAP_UNICODE bor ?SRVCAP_LARGEFILES.

%% Close the socket and schedule the next attempt (next server in the list)
%% with exponential backoff.
fail(S, Reason) when S#state.servers =/= [] ->
    close_sock(S#state.sock),
    Attempts = S#state.attempts + 1,
    Delay = backoff_delay(Attempts, S#state.backoff_ms, S#state.backoff_max_ms),
    erlang:send_after(Delay, self(), connect),
    S#state{sock = undefined, stream = plain, phase = disconnected, buffer = <<>>,
            client_id = undefined, server_flags = undefined,
            server_users = undefined, server_files = undefined,
            tick_ref = undefined, login_ref = undefined, connect_ref = undefined,
            last_error = Reason, attempts = Attempts};
fail(S, Reason) ->
    close_sock(S#state.sock),
    S#state{sock = undefined, stream = plain, phase = disconnected, buffer = <<>>,
            client_id = undefined, server_flags = undefined,
            server_users = undefined, server_files = undefined,
            tick_ref = undefined, login_ref = undefined, connect_ref = undefined,
            last_error = Reason, attempts = S#state.attempts + 1}.

backoff_delay(Attempts, Base, Max) ->
    min(Max, Base bsl min(max(Attempts - 1, 0), 20)).

%% --- receiving ---------------------------------------------------------------

drain(S = #state{sock = undefined}) ->
    S;
drain(S = #state{buffer = Buffer}) ->
    case edl_ed2k_wire:decode_frame(Buffer) of
        {ok, #{opcode := Opcode, payload := Payload}, Rest} ->
            S1 = S#state{buffer = Rest},
            S2 = case edl_ed2k_wire:decode_server_full(Opcode, Payload) of
                     {ok, Msg} -> handle_message(Msg, S1);
                     {error, _} -> fail(S1, {bad_server_message, Opcode})
                 end,
            drain(S2);
        more ->
            S;
        {error, Reason} ->
            fail(S, {frame, Reason})
    end.

handle_message({id_change, Id}, S) ->
    logged_in(Id, undefined, S);
handle_message({id_change, Id, Flags}, S) ->
    logged_in(Id, Flags, S);
handle_message({reject, Reason}, S) ->
    fail(S, {rejected, Reason});
handle_message({server_status, Users, Files}, S) ->
    S#state{server_users = Users, server_files = Files};
handle_message({server_message, Msg}, S) ->
    logger:info("edl: received ed2k server message (~B bytes)", [byte_size(Msg)]),
    S;
handle_message({found_sources, Hash, Sources}, S) ->
    add_sources(Hash, Sources, S);
handle_message({callback_requested, Ip, Port}, S) ->
    handle_message({callback_requested, Ip, Port, 0, undefined}, S);
handle_message({callback_requested, <<A,B,C,D>>, Port, Flags, User},
               #state{phase = connected,client_id = Local,share = Share} = S)
  when Local > 0,Local < ?LOW_ID_LIMIT,is_pid(Share) ->
    %% BaseClient.cpp SetConnectOptions: support, request, require.
    case edl_ed2k_obfuscation:enabled() andalso Flags band 1 =/= 0 andalso
         is_binary(User) andalso User =/= <<0:128>> of
        true -> return_callback({A,B,C,D},Port,User,S);
        false when Flags band 4 =/= 0 -> S;
        false -> return_callback({A,B,C,D},Port,undefined,S)
    end;
handle_message({callback_requested, Ip, Port, _, _}, S) ->
    notify(S, {ed2k_callback_requested, Ip, Port}),
    S;
handle_message(callback_fail, S) ->
    S;
handle_message({server_list, _}, S) ->
    S;
handle_message({unknown, _, _}, S) ->
    S.

logged_in(Id, Flags, S = #state{phase = waiting_login}) ->
    logger:info("edl: ed2k server connected"),
    %% a fresh login asks for sources of every wanted file again
    Wanted = maps:map(fun(_, Info) -> Info#{last_ask => undefined} end, S#state.wanted),
    S1 = S#state{phase = connected, client_id = Id, callbacks = #{},
                 server_flags = case Flags of undefined -> 0; _ -> Flags end,
                 attempts = 0, login_ref = undefined, last_error = undefined,
                 wanted = Wanted},
    S2 = start_tick(S1),
    publish_wanted(S2);
logged_in(Id, undefined, S) ->
    %% a server may re-assign the client id with a bare 4-byte IDCHANGE;
    %% the capabilities learned at login stay
    S#state{client_id = Id};
logged_in(Id, Flags, S) ->
    S#state{client_id = Id, server_flags = Flags}.

start_tick(S = #state{tick_ref = undefined, phase = connected}) ->
    Ref = make_ref(),
    erlang:send_after(S#state.tick_ms, self(), {tick, Ref}),
    S#state{tick_ref = Ref};
start_tick(S) ->
    S.

%% --- periodic work -----------------------------------------------------------

tick(S = #state{wanted = Wanted}) ->
    Now = now_ms(),
    S1 = case map_size(Wanted) > 0 andalso Now - S#state.last_offer >= S#state.offer_interval_ms of
             true -> send_offers(S);
             false -> S
         end,
    S2 = maps:fold(fun(Hash, Info, Acc) -> maybe_ask(Hash, Info, Now, Acc) end, S1, Wanted),
    case S2#state.sock =/= undefined andalso Now - S2#state.last_send >= S#state.keepalive_ms of
        true -> send(S2, {offer_files, []});   %% empty OFFERFILES is the keepalive
        false -> S2
    end.

publish_wanted(S = #state{wanted = Wanted}) when map_size(Wanted) =:= 0 ->
    S;
publish_wanted(S) ->
    S1 = send_offers(S),
    Now = now_ms(),
    maps:fold(fun(Hash, Info, Acc) -> maybe_ask(Hash, Info, Now, Acc) end, S1, S1#state.wanted).

send_offers(S = #state{wanted = Wanted}) ->
    Entries = [offer_entry(Hash, Info, S) || {Hash, Info} <- maps:to_list(Wanted)],
    S1 = send(S, {offer_files, Entries}),
    S1#state{last_offer = now_ms()}.

maybe_ask(Hash, Info = #{size := Size}, Now, S) ->
    Due = case maps:get(last_ask, Info, undefined) of
              undefined -> true;
              Last -> Now - Last >= S#state.ask_interval_ms
          end,
    case Due andalso S#state.sock =/= undefined of
        false ->
            S;
        true ->
            S1 = send(S, {get_sources, Hash, Size}),
            case S1#state.sock of
                undefined ->
                    S1;
                _ ->
                    Wanted = S1#state.wanted,
                    S1#state{wanted = Wanted#{Hash => Info#{last_ask => Now}}}
            end
    end.

offer_entry(Hash, #{size := Size, name := Name}, S) ->
    {Id, Port} = offer_identity(S),
    Tags = [{?TAG_FILENAME, {str, Name}} | filesize_tags(Size)],
    {Hash, Id, Port, Tags}.

%% aMule (KnownFile.cpp): incomplete files are offered with the marker id/port
%% when the server supports compression, else with our own high id and port,
%% else with zeros.
offer_identity(#state{server_flags = Flags, client_id = Id, port = Port}) ->
    Compression = is_integer(Flags) andalso (Flags band ?SRVCAP_ZLIB) =/= 0,
    case Compression of
        true ->
            {?FILE_INCOMPLETE_ID, ?FILE_INCOMPLETE_PORT};
        false when is_integer(Id), Id >= ?LOW_ID_LIMIT ->
            {Id, Port};
        false ->
            {0, 0}
    end.

filesize_tags(Size) when Size =< 16#FFFFFFFF ->
    [{?TAG_FILESIZE, {u32, Size}}];
filesize_tags(Size) ->
    [{?TAG_FILESIZE, {u32, Size band 16#FFFFFFFF}},
     {?TAG_FILESIZE_HI, {u32, Size bsr 32}}].

add_sources(Hash, Sources, S = #state{wanted = Wanted, max_sources_per_file = Max}) ->
    case maps:find(Hash, Wanted) of
        error ->
            S;
        {ok, Info = #{sources := Seen}} ->
            New = new_sources(Sources, Seen, Max - map_size(Seen)),
            case New of
                [] ->
                    S;
                _ ->
                    Seen1 = lists:foldl(fun(Pair, Acc) -> Acc#{Pair => true} end, Seen, New),
                    notify(S, {ed2k_sources, Hash, New}),
                    S#state{wanted = Wanted#{Hash => Info#{sources => Seen1}}}
            end
    end.

new_sources(Sources, Seen, Room) ->
    new_sources(Sources, Seen, #{}, Room, []).

new_sources([], _Seen, _Taken, _Room, Acc) ->
    lists:reverse(Acc);
new_sources(_Sources, _Seen, _Taken, Room, Acc) when Room =< 0 ->
    lists:reverse(Acc);
new_sources([{Id, Port} = Src | Rest], Seen, Taken, Room, Acc)
  when is_integer(Id), Id =/= 0, is_integer(Port), Port > 0, Port =< 65535 ->
    case maps:is_key(Src, Seen) orelse maps:is_key(Src, Taken) of
        true -> new_sources(Rest, Seen, Taken, Room, Acc);
        false -> new_sources(Rest, Seen, Taken#{Src => true}, Room - 1, [Src | Acc])
    end;
new_sources([_ | Rest], Seen, Taken, Room, Acc) ->
    new_sources(Rest, Seen, Taken, Room, Acc).

%% Subscribers are monitored (a dead one is pruned on DOWN) and a slow one
%% whose mailbox is already at the bound is skipped, following edl_events.
notify(S, Msg) ->
    lists:foreach(fun(Pid) -> deliver(Pid, Msg) end, maps:keys(S#state.subscribers)),
    ok.

deliver(Pid, Msg) ->
    try process_info(Pid, message_queue_len) of
        {message_queue_len, Len} when Len >= ?MAX_SUBSCRIBER_QUEUE -> ok;
        {message_queue_len, _} -> Pid ! Msg;
        undefined -> ok
    catch
        _:_ -> ok
    end.

%% --- helpers -----------------------------------------------------------------

opt(Key, Opts, App, EnvKey, Default) ->
    maps:get(Key, Opts, application:get_env(App, EnvKey, Default)).

normalize_servers(Servers) when is_list(Servers) ->
    [{normalize_host(Host), Port}
     || {Host, Port} <- Servers,
        is_integer(Port), Port >= 1, Port =< 65535];
normalize_servers(_) ->
    [].

normalize_host(Host) when is_binary(Host) ->
    Host;
normalize_host(Host) when is_list(Host) ->
    unicode:characters_to_binary(Host);
normalize_host(Host) ->
    Host.

host_arg(Host) when is_binary(Host) ->
    binary_to_list(Host);
host_arg(Host) ->
    Host.

client_hash(Opts, StateDir) ->
    case maps:get(client_hash, Opts, undefined) of
        Hash when is_binary(Hash), byte_size(Hash) =:= 16 ->
            {ok, Hash};
        undefined ->
            File = filename:join(StateDir, <<"ed2k.hash">>),
            case file:read_file(File) of
                {ok, <<Hash:16/binary>>} ->
                    {ok, Hash};
                _ ->
                    Hash = crypto:strong_rand_bytes(16),
                    _ = filelib:ensure_dir(File),
                    case file:write_file(File, Hash) of
                        ok -> ok;
                        {error, Reason} ->
                            logger:warning("edl: cannot persist the ed2k client hash (~0p)", [Reason])
                    end,
                    {ok, Hash}
            end;
        _Other ->
            {error, bad_client_hash}
    end.

to_binary(V) when is_binary(V), byte_size(V) =< 65535 ->
    {ok, V};
to_binary(V) when is_binary(V) ->
    {error, bad_nickname};
to_binary(V) when is_list(V) ->
    try unicode:characters_to_binary(V) of
        B when is_binary(B), byte_size(B) =< 65535 -> {ok, B};
        _ -> {error, bad_nickname}
    catch
        _:_ -> {error, bad_nickname}
    end;
to_binary(_) ->
    {error, bad_nickname}.

valid_port(P) when is_integer(P), P >= 0, P =< 65535 -> true;
valid_port(_) -> false.

build_status(S) ->
    #{state => S#state.phase,
      server => S#state.current,
      client_id => S#state.client_id,
      high_id => case S#state.client_id of
                     undefined -> undefined;
                     Id -> Id >= ?LOW_ID_LIMIT
                 end,
      server_flags => S#state.server_flags,
      attempts => S#state.attempts,
      wanted => map_size(S#state.wanted),
      sources => maps:map(fun(_, #{sources := Seen}) -> map_size(Seen) end, S#state.wanted),
      subscribers => map_size(S#state.subscribers),
      server_users => S#state.server_users,
      server_files => S#state.server_files,
      last_error => S#state.last_error}.

now_ms() ->
    erlang:monotonic_time(millisecond).


close_sock(Sock) ->
    _ = try gen_tcp:close(Sock) catch _:_ -> ok end,
    ok.

greeting(#state{phase = connected,client_id = Id,sock = Sock}) ->
    case inet:peername(Sock) of
        {ok,{{A,B,C,D},Port}} -> {Id,{<<A,B,C,D>>,Port}};
        _ -> none
    end;
greeting(_) -> none.

%% A low-ID client dials back as an uploader. Never fan this out to
%% all downloads or let the server direct a public peer onto a LAN.
return_callback(IP,Port,Target,#state{returning = R,sock = Sock} = S) when map_size(R)<16,Port>0 ->
    case inet:peername(Sock) of
        {ok,{From,_}} when tuple_size(From) =:= 4 ->
            case edl_ed2k:allowed_source(From,IP) andalso not lists:member({IP,Port},maps:values(R)) of
                true ->
                    Opts = #{mode => callback,server => self(),share => S#state.share,
                             target_user => Target,
                             my_port => S#state.port,my_hash => S#state.client_hash,
                             my_id => S#state.client_id,nickname => S#state.nickname,
                             upload_rate => application:get_env(edl_engine,max_upload_rate,0)*1024,
                             addr => {IP,Port}},
                    case edl_ed2k_peer:start(Opts) of
                        {ok,Pid} -> S#state{returning = R#{monitor(process,Pid) => {IP,Port}}};
                        _ -> S
                    end;
                false -> S
            end;
        _ -> S
    end;
return_callback(_,_,_,S) -> S.
