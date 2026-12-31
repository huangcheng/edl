%% In-test loopback eD2k peer speaking the uploader side of the client
%% protocol for the edl_ed2k download tests. It listens on 127.0.0.1 with an
%% ephemeral port, answers HELLO with HELLOANSWER, serves one file through
%% REQUESTFILENAME / SETREQFILEID / HASHSETREQUEST / STARTUPLOADREQ /
%% REQUESTPARTS, and records every decoded client message with its arrival
%% time for assertions.
%%
%% Opts: #{file => binary(), name => binary(), hash => binary(16),
%%         hashset => [binary(16)] (default: the correct hashset),
%%         mode => #{no_file => boolean(),
%%                   queue => #{rank => R, accept_after => N},
%%                   corrupt => #{part => P, times => N | always},
%%                   status_count => integer()}}
-module(edl_ed2k_test_peer).
-behaviour(gen_server).

-include_lib("edl_ed2k_core/include/edl_ed2k_wire.hrl").

-export([start/1, stop/1, port/1, log/1, messages/1, clear/1, connections/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-record(state, {
    listen :: gen_tcp:socket(),
    port :: inet:port_number(),
    file :: binary(),
    name :: binary(),
    hash :: binary(),
    hashset :: [binary()],
    mode :: map(),
    conns = [] :: [gen_tcp:socket()],
    buffers = #{} :: #{gen_tcp:socket() => binary()},
    uploads = #{} :: #{gen_tcp:socket() => map()},
    log = [] :: [{integer(), term()}],
    connections = 0 :: non_neg_integer()
}).

start(Opts) ->
    gen_server:start(?MODULE, Opts, []).

stop(Pid) ->
    _ = try gen_server:stop(Pid) catch _:_ -> ok end,
    ok.

port(Pid) ->
    gen_server:call(Pid, port).

%% [{ArrivalMs, Term}] in arrival order.
log(Pid) ->
    gen_server:call(Pid, log).

messages(Pid) ->
    [Term || {_T, Term} <- log(Pid)].

clear(Pid) ->
    gen_server:call(Pid, clear).

connections(Pid) ->
    gen_server:call(Pid, connections).

%% --- gen_server --------------------------------------------------------------

init(Opts) ->
    process_flag(trap_exit, true),
    File = maps:get(file, Opts),
    Hash = case maps:find(hash, Opts) of
               {ok, ConfiguredHash} -> ConfiguredHash;
               error -> edl_ed2k_hash:root_hash(File)
           end,
    Hashset = case maps:find(hashset, Opts) of
                  {ok, Configured} -> Configured;
                  error -> default_hashset(File)
              end,
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false}, {packet, raw},
                                      {reuseaddr, true}, {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Listen),
    Self = self(),
    _Acceptor = spawn(fun() -> accept_loop(Listen, Self) end),
    {ok, #state{listen = Listen, port = Port, file = File,
                name = maps:get(name, Opts, <<"file.bin">>), hash = Hash,
                hashset = Hashset, mode = maps:get(mode, Opts, #{})}}.

default_hashset(File) ->
    Size = byte_size(File),
    case edl_ed2k_hash:hashset_count(Size) of
        0 -> [];
        _ -> edl_ed2k_hash:part_hashes(File)
    end.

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

handle_call(port, _From, S) ->
    {reply, S#state.port, S};
handle_call(log, _From, S) ->
    {reply, lists:reverse(S#state.log), S};
handle_call(clear, _From, S) ->
    {reply, ok, S#state{log = []}};
handle_call(connections, _From, S) ->
    {reply, S#state.connections, S};
handle_call(_Req, _From, S) ->
    {reply, {error, unknown_call}, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({accepted, Sock}, S) ->
    case inet:setopts(Sock, [{active, once}]) of
        ok ->
            {noreply, S#state{conns = [Sock | S#state.conns],
                              buffers = (S#state.buffers)#{Sock => <<>>},
                              uploads = (S#state.uploads)#{Sock => #{start_uploads => 0, accepted => false}},
                              connections = S#state.connections + 1}};
        {error, _} ->
            {noreply, drop_conn(Sock, S)}
    end;
handle_info({tcp, Sock, Data}, S) ->
    Buffer = <<(maps:get(Sock, S#state.buffers, <<>>))/binary, Data/binary>>,
    S1 = drain(Sock, Buffer, S),
    case lists:member(Sock, S1#state.conns) of
        true ->
            _ = inet:setopts(Sock, [{active, once}]),
            {noreply, S1};
        false ->
            {noreply, S1}
    end;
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
            buffers = maps:remove(Sock, S#state.buffers),
            uploads = maps:remove(Sock, S#state.uploads)}.

drain(Sock, Buffer, S) ->
    case edl_ed2k_wire:decode_frame(Buffer) of
        {ok, #{protocol := Proto, opcode := Opcode, payload := Payload}, Rest} ->
            case edl_ed2k_wire:decode_client(Proto, Opcode, Payload) of
                {ok, Msg} ->
                    Now = erlang:monotonic_time(millisecond),
                    S1 = S#state{log = [{Now, Msg} | S#state.log],
                                 buffers = (S#state.buffers)#{Sock => Rest}},
                    S2 = respond(Sock, Msg, S1),
                    drain(Sock, Rest, S2);
                {error, _} ->
                    drop_conn(Sock, S)
            end;
        more ->
            S#state{buffers = (S#state.buffers)#{Sock => Buffer}};
        {error, _} ->
            drop_conn(Sock, S)
    end.

send(Sock, Msg) ->
    _ = try gen_tcp:send(Sock, edl_ed2k_wire:encode(Msg)) catch _:_ -> ok end,
    ok.

respond(Sock, {hello, Hash, Id, Port, Tags, {_,_}}, S) ->
    respond(Sock,{hello,Hash,Id,Port,Tags},S);
respond(Sock, {hello, _Hash, _Id, _Port, _Tags}, S) ->
    Tags = [{?CT_NAME, {str, <<"testpeer">>}},{?CT_EMULE_VERSION,{u32,16#03040D80}}] ++
        [{?CT_EMULE_MISCOPTIONS1,{u32,3 bsl 12}} || maps:is_key(sx1,S#state.mode)] ++
        [{?CT_EMULE_MISCOPTIONS1,{u32,2}} || maps:is_key(multi,S#state.mode)] ++
        [{?CT_EMULE_MISCOPTIONS2, {u32, ?SUPPORTS_SX2}} ||
            maps:is_key(sx, S#state.mode) orelse maps:is_key(multi,S#state.mode)],
    send(Sock, {hello_answer, binary:copy(<<16#22>>, 16), 16#04030201, 4662, Tags}),
    S;
respond(Sock,{request_sources,Hash},S) ->
    send(Sock,{answer_sources,3,Hash,maps:get(sx1,S#state.mode)}),
    S;
respond(Sock, {multi_sources2,4,0,Hash},S) ->
    send(Sock,{answer_sources2,4,Hash,maps:get(multi,S#state.mode)}),
    S;
respond(Sock, {request_sources2, 4, 0, Hash}, S) ->
    Message = {answer_sources2, 4, Hash, maps:get(sx, S#state.mode)},
    send(Sock, Message),
    send(Sock, Message),
    S;
respond(Sock, {request_filename, Hash}, S) ->
    case no_file(S) orelse Hash =/= S#state.hash of
        true -> send(Sock, {file_req_ans_no_fil, Hash});
        false -> send(Sock, {req_filename_answer, Hash, S#state.name})
    end,
    S;
respond(Sock, {set_req_file_id, Hash}, S) ->
    case no_file(S) orelse Hash =/= S#state.hash of
        true ->
            send(Sock, {file_req_ans_no_fil, Hash});
        false ->
            %% 0 is aMule's OP_FILESTATUS count for a complete shared file
            Count = maps:get(status_count, S#state.mode, 0),
            send(Sock, {file_status, Hash, Count, maps:get(status_bits,S#state.mode,<<>>)})
    end,
    S;
respond(Sock, {hashset_request, Hash}, S) ->
    case no_file(S) orelse Hash =/= S#state.hash of
        true -> send(Sock, {file_req_ans_no_fil, Hash});
        false -> send(Sock, {hashset_answer, Hash, S#state.hashset})
    end,
    S;
respond(Sock, {start_upload_req, _Hash}, S) ->
    U = maps:get(Sock, S#state.uploads, #{start_uploads => 0, accepted => false}),
    N = maps:get(start_uploads, U) + 1,
    S1 = S#state{uploads = (S#state.uploads)#{Sock => U#{start_uploads => N}}},
    Ignore = maps:get(ignore_first_uploads, S#state.mode, 0),
    case N =< Ignore of
        true ->
            %% leave this upload request unanswered
            S1;
        false ->
            case S#state.mode of
                #{queue := #{rank := Rank, accept_after := AcceptAfter}} when N =< AcceptAfter ->
                    send(Sock, {queue_ranking, Rank}),
                    S1;
                _ ->
                    send(Sock, accept_upload_req),
                    S1#state{uploads = (S1#state.uploads)#{Sock => U#{start_uploads => N, accepted => true}}}
            end
    end;
respond(Sock, {request_parts, Hash, Ranges}, S) ->
    case upload_accepted(Sock, S) of
        true ->
            serve_blocks(S, Hash, Ranges,
                         fun({Start, _End}, Data) -> fragments(Sock,Hash,Start,Data,S#state.mode) end);
        false ->
            S
    end;
respond(Sock, {request_parts_i64, Hash, Ranges}, S) ->
    case upload_accepted(Sock, S) of
        true ->
            serve_blocks(S, Hash, Ranges,
                         fun({Start, _End}, Data) -> send(Sock, {sending_part_i64, Hash, Start, Data}) end);
        false ->
            S
    end;
respond(_Sock, _Msg, S) ->
    S.

upload_accepted(Sock, S) ->
    maps:get(accepted, maps:get(Sock, S#state.uploads,
                                #{start_uploads => 0, accepted => false})).

%% Serve each requested range from the file, corrupting the first block of
%% the configured part while the corrupt counter allows it.
serve_blocks(S, _Hash, Ranges, SendFun) ->
    lists:foldl(
      fun({Start, End} = Range, Acc) ->
          Len = End - Start,
          Data = binary:part(Acc#state.file, Start, Len),
          {Data2, Acc1} = maybe_corrupt(Start, Data, Acc),
          SendFun(Range, Data2),
          Acc1
      end, S, Ranges).

maybe_corrupt(Start, Data, S) ->
    case S#state.mode of
        #{corrupt := #{part := Part} = Corrupt} ->
            PartSize = edl_ed2k_hash:part_size(),
            FirstBlockOfPart = Part * PartSize,
            case Start =:= FirstBlockOfPart andalso byte_size(Data) > 0 of
                true ->
                    case maps:get(times, Corrupt) of
                        always ->
                            {corrupt(Data), S};
                        N when is_integer(N), N > 0 ->
                            {corrupt(Data), S#state{mode = (S#state.mode)#{corrupt => Corrupt#{times => N - 1}}}};
                        _ ->
                            {Data, S}
                    end;
                false ->
                    {Data, S}
            end;
        _ ->
            {Data, S}
    end.

corrupt(<<B, Rest/binary>>) ->
    <<(B bxor 16#FF), Rest/binary>>;
corrupt(Data) ->
    Data.

no_file(S) ->
    maps:get(no_file, S#state.mode, false).

fragments(Sock,Hash,Start,Data,#{fragment := packed}) ->
    Z = zlib:compress(Data),
    <<A:3/binary,B/binary>> = Z,
    send(Sock,{compressed_part,Hash,Start,byte_size(Z),A}),
    send(Sock,{compressed_part,Hash,Start,byte_size(Z),B});
fragments(Sock,Hash,Start,<<A:100/binary,B/binary>>,#{fragment := plain}) ->
    send(Sock,{sending_part,Hash,Start,A}),
    send(Sock,{sending_part,Hash,Start+100,B});
fragments(Sock,Hash,Start,Data,_) -> send(Sock,{sending_part,Hash,Start,Data}).
