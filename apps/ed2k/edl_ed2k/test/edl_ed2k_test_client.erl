%% Minimal raw eD2k client for upload tests: connects, sends one encoded
%% client message at a time and reads one decoded server-side reply frame.
-module(edl_ed2k_test_client).

-include_lib("edl_ed2k_core/include/edl_ed2k_wire.hrl").

-export([connect/1, send/2, recv/2, recv_match/3, close/1, hello/2]).

connect(Port) ->
    gen_tcp:connect({127, 0, 0, 1}, Port,
                    [binary, {active, false}, {packet, raw}, {nodelay, true}], 2000).

send(Sock, Msg) ->
    gen_tcp:send(Sock, edl_ed2k_wire:encode(Msg)).

%% Read one frame: {ok, Term} | timeout | closed | {error, term()}.
recv(Sock, TimeoutMs) ->
    case gen_tcp:recv(Sock, 5, TimeoutMs) of
        {ok, <<Proto:8, Len:32/little>>} ->
            case gen_tcp:recv(Sock, Len, TimeoutMs) of
                {error, timeout} ->
                    timeout;
                {error, closed} ->
                    closed;
                {ok, Body} ->
                    Frame = <<Proto:8, Len:32/little, Body/binary>>,
                    case edl_ed2k_wire:decode_frame(Frame) of
                        {ok, #{protocol := P, opcode := Op, payload := Pay}, <<>>} ->
                            edl_ed2k_wire:decode_client(P, Op, Pay);
                        Other ->
                            Other
                    end;
                {error, _} = E ->
                    E
            end;
        {error, timeout} ->
            timeout;
        {error, closed} ->
            closed;
        {error, _} = E ->
            E
    end.

%% Receive frames until one matches Pred; other frames are skipped.
recv_match(Sock, Pred, TimeoutMs) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    recv_match_loop(Sock, Pred, Deadline).

recv_match_loop(Sock, Pred, Deadline) ->
    Left = Deadline - erlang:monotonic_time(millisecond),
    case Left =< 0 of
        true ->
            timeout;
        false ->
            case recv(Sock, Left) of
                {ok, Term} ->
                    case Pred(Term) of
                        true -> {ok, Term};
                        false -> recv_match_loop(Sock, Pred, Deadline)
                    end;
                Other ->
                    Other
            end
    end.

%% Perform the downloader hello and wait for the hello answer.
hello(Sock, MyHash) ->
    send(Sock, {hello, MyHash, 0, 0, [{?CT_NAME, {str, <<"raw-client">>}}]}),
    recv_match(Sock, fun({hello_answer, _, _, _, _, {_,_}}) -> true; ({hello_answer, _, _, _, _}) -> true; (_) -> false end, 2000).

close(Sock) ->
    _ = gen_tcp:close(Sock),
    ok.
