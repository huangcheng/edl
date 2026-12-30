%% In-test loopback eD2k server for the edl_ed2k suite. Listens on
%% 127.0.0.1 with an ephemeral port, decodes client frames with the wire
%% codec, records every message it receives and answers LOGINREQUEST
%% according to its mode: accept (IDCHANGE), reject (REJECT) or silent.
%% Tests push server packets (FOUNDSOURCES, CALLBACKREQUESTED, ...) through
%% push/2. It also carries the suite's small filesystem helpers so the
%% edl_ed2k tests stay self-contained.
-module(edl_ed2k_test_server).
-behaviour(gen_server).

-include_lib("kernel/include/file.hrl").

-export([start/0, start/1, stop/1, port/1, messages/1, clear/1, push/2, push_raw/2,
         set_mode/2, connections/1]).
-export([mk_tmp_dir/0, rm_rf/1, wait_for/2, wait_for/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-record(state, {
    listen :: gen_tcp:socket(),
    port :: inet:port_number(),
    mode :: accept | reject | silent,
    id :: non_neg_integer(),
    flags :: non_neg_integer() | undefined,
    reject_reason :: byte(),
    conns = [] :: [gen_tcp:socket()],
    buffers = #{} :: #{gen_tcp:socket() => binary()},
    messages = [] :: [term()],
    connections = 0 :: non_neg_integer()
}).

%% Opts: #{mode => accept | reject | silent (default accept),
%%         id => non_neg_integer() (assigned client id), flags => integer(),
%%         reject_reason => byte() (default 2)}
start() ->
    start(#{}).

start(Opts) ->
    gen_server:start(?MODULE, Opts, []).

stop(Pid) ->
    gen_server:stop(Pid).

port(Pid) ->
    gen_server:call(Pid, port).

%% Received messages in arrival order.
messages(Pid) ->
    gen_server:call(Pid, messages).

clear(Pid) ->
    gen_server:call(Pid, clear).

%% Send one server message (a wire term, e.g. {found_sources, Hash, Sources})
%% to every connected client.
push(Pid, Msg) ->
    gen_server:call(Pid, {push, Msg}).

%% Send raw bytes to every connected client (malformed-input tests).
push_raw(Pid, Bytes) ->
    gen_server:call(Pid, {push_raw, Bytes}).

set_mode(Pid, Mode) ->
    gen_server:call(Pid, {set_mode, Mode}).

%% Number of connections accepted since start; not decremented when a
%% connection closes.
connections(Pid) ->
    gen_server:call(Pid, connections).

%% --- gen_server --------------------------------------------------------------

init(Opts) ->
    process_flag(trap_exit, true),
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false}, {packet, raw},
                                      {reuseaddr, true}, {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Listen),
    Self = self(),
    _Acceptor = spawn(fun() -> accept_loop(Listen, Self) end),
    {ok, #state{listen = Listen, port = Port,
                mode = maps:get(mode, Opts, accept),
                id = maps:get(id, Opts, 16#04030201),
                flags = maps:get(flags, Opts, undefined),
                reject_reason = maps:get(reject_reason, Opts, 2)}}.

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
            %% transient conditions (emfile, ...) must not end the acceptor
            timer:sleep(10),
            accept_loop(Listen, Owner)
    end.

handle_call(port, _From, S) ->
    {reply, S#state.port, S};
handle_call(messages, _From, S) ->
    {reply, lists:reverse(S#state.messages), S};
handle_call(clear, _From, S) ->
    {reply, ok, S#state{messages = []}};
handle_call({push_latest,Msg},_,#state{conns = [Sock|_]} = S) ->
    {reply,gen_tcp:send(Sock,edl_ed2k_wire:encode(Msg)),S};
handle_call({push, Msg}, _From, S) ->
    Frame = edl_ed2k_wire:encode(Msg),
    lists:foreach(fun(Sock) -> _ = try gen_tcp:send(Sock, Frame) catch _:_ -> ok end end, S#state.conns),
    {reply, ok, S};
handle_call({push_raw, Bytes}, _From, S) ->
    lists:foreach(fun(Sock) -> _ = try gen_tcp:send(Sock, Bytes) catch _:_ -> ok end end, S#state.conns),
    {reply, ok, S};
handle_call({set_mode, Mode}, _From, S) ->
    {reply, ok, S#state{mode = Mode}};
handle_call(connections, _From, S) ->
    {reply, S#state.connections, S};
handle_call(_Req, _From, S) ->
    {reply, {error, unknown_call}, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({accepted, Sock}, S) ->
    _ = inet:setopts(Sock, [{active, once}]),
    {noreply, S#state{conns = [Sock | S#state.conns],
                      buffers = (S#state.buffers)#{Sock => <<>>},
                      connections = S#state.connections + 1}};
handle_info({tcp, Sock, Data}, S) ->
    Buffer = <<(maps:get(Sock, S#state.buffers, <<>>))/binary, Data/binary>>,
    S1 = drain(Sock, Buffer, S),
    %% a dropped connection already closed the socket; setopts then just fails
    _ = inet:setopts(Sock, [{active, once}]),
    {noreply, S1};
handle_info({tcp_closed, Sock}, S) ->
    {noreply, drop_conn(Sock, S)};
handle_info({tcp_error, Sock, _Reason}, S) ->
    {noreply, drop_conn(Sock, S)};
handle_info({'EXIT', _Pid, _Reason}, S) ->
    {noreply, S};
handle_info(_Info, S) ->
    {noreply, S}.

terminate(_Reason, S) ->
    _ = try gen_tcp:close(S#state.listen) catch _:_ -> ok end,
    lists:foreach(fun(Sock) -> _ = try gen_tcp:close(Sock) catch _:_ -> ok end end, S#state.conns),
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.

drop_conn(Sock, S) ->
    _ = try gen_tcp:close(Sock) catch _:_ -> ok end,
    S#state{conns = lists:delete(Sock, S#state.conns),
            buffers = maps:remove(Sock, S#state.buffers)}.

drain(Sock, Buffer, S) ->
    case edl_ed2k_wire:decode_frame(Buffer) of
        {ok, #{opcode := Opcode, payload := Payload}, Rest} ->
            S1 = record(Sock, Opcode, Payload, S#state{buffers = (S#state.buffers)#{Sock => Rest}}),
            drain(Sock, Rest, S1);
        more ->
            S#state{buffers = (S#state.buffers)#{Sock => Buffer}};
        {error, _Reason} ->
            %% drop the connection on garbage
            S1 = drop_conn(Sock, S),
            S1
    end.

record(Sock, Opcode, Payload, S) ->
    case edl_ed2k_wire:decode_server(Opcode, Payload) of
        {ok, Msg} ->
            S1 = S#state{messages = [Msg | S#state.messages]},
            respond(Sock, Msg, S1);
        {error, _} ->
            S#state{messages = [{undecodable, Opcode, Payload} | S#state.messages]}
    end.

respond(Sock, {login_request, _Hash, _Port, _Tags}, S) ->
    case S#state.mode of
        accept ->
            Msg = case S#state.flags of
                      undefined -> {id_change, S#state.id};
                      Flags -> {id_change, S#state.id, Flags}
                  end,
            _ = try gen_tcp:send(Sock, edl_ed2k_wire:encode(Msg)) catch _:_ -> ok end,
            S;
        reject ->
            _ = try gen_tcp:send(Sock, edl_ed2k_wire:encode({reject, S#state.reject_reason})) catch _:_ -> ok end,
            S;
        silent ->
            S
    end;
respond(_Sock, _Msg, S) ->
    S.

%% --- small test helpers ------------------------------------------------------

mk_tmp_dir() ->
    mk_tmp_dir(10).

mk_tmp_dir(0) ->
    erlang:error(no_tmp_dir);
mk_tmp_dir(Attempts) ->
    Base = unicode:characters_to_binary(os:getenv("TEMP", "/tmp")),
    Name = <<"edl_ed2k_test_",
             (integer_to_binary(erlang:unique_integer([positive])))/binary, "_",
             (list_to_binary(os:getpid()))/binary>>,
    Dir = filename:join(Base, Name),
    case file:make_dir(Dir) of
        ok -> Dir;
        {error, eexist} -> mk_tmp_dir(Attempts - 1);
        {error, Reason} -> erlang:error({make_tmp_dir, Reason})
    end.

rm_rf(Path) ->
    case file:read_file_info(Path) of
        {ok, #file_info{type = directory}} ->
            case file:list_dir(Path) of
                {ok, Entries} ->
                    lists:foreach(fun(E) -> rm_rf(filename:join(Path, E)) end, Entries);
                {error, _} ->
                    ok
            end,
            _ = file:del_dir(Path),
            ok;
        _ ->
            _ = file:delete(Path),
            ok
    end.

%% Poll Fun until it returns true or TimeoutMs elapses.
wait_for(Fun, TimeoutMs) ->
    wait_for(Fun, TimeoutMs, 10).

wait_for(Fun, TimeoutMs, IntervalMs) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    wait_loop(Fun, Deadline, IntervalMs).

wait_loop(Fun, Deadline, IntervalMs) ->
    case Fun() of
        true ->
            true;
        _ ->
            case erlang:monotonic_time(millisecond) >= Deadline of
                true -> false;
                false -> timer:sleep(IntervalMs), wait_loop(Fun, Deadline, IntervalMs)
            end
    end.
