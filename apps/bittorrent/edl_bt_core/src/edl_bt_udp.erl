%% UDP tracker wire format (BEP-15). Pure codec; I/O lives in edl_bt_announcer.
-module(edl_bt_udp).

-export([connect_request/1, parse_connect/2, announce_request/1, parse_announce/2, parse_announce/3,
         event_id/1]).

-define(PROTOCOL_ID, 16#41727101980).
-define(ACTION_CONNECT, 0).
-define(ACTION_ANNOUNCE, 1).
-define(ACTION_ERROR, 3).

-spec event_id(none | completed | started | stopped) -> 0..3.
event_id(none) -> 0;
event_id(completed) -> 1;
event_id(started) -> 2;
event_id(stopped) -> 3.

%% connect request: <protocol_id 8><action 4><transaction_id 4>
-spec connect_request(pos_integer()) -> binary().
connect_request(TransactionId) ->
    <<?PROTOCOL_ID:64, ?ACTION_CONNECT:32, TransactionId:32>>.

%% connect response: <action 4><transaction_id 4><connection_id 8>
%% error response:   <action 3><transaction_id 4><message>
-spec parse_connect(binary(), pos_integer()) -> {ok, binary()} | {error, term()}.
parse_connect(<<?ACTION_ERROR:32, TransactionId:32, Msg/binary>>, TransactionId) ->
    {error, {tracker_error, Msg}};
parse_connect(<<?ACTION_CONNECT:32, TransactionId:32, ConnectionId:8/binary>>, TransactionId) ->
    {ok, ConnectionId};
parse_connect(_, _) ->
    {error, bad_connect_response}.

%% announce request (98 bytes):
%% <connection_id 8><action 4><transaction_id 4><info_hash 20><peer_id 20>
%% <downloaded 8><left 8><uploaded 8><event 4><ip 4><key 4><numwant 4><port 2>
-spec announce_request(map()) -> binary().
announce_request(#{connection_id := ConnId, transaction_id := TId, info_hash := IH,
                   peer_id := PeerId, downloaded := Downloaded, left := Left,
                   uploaded := Uploaded, event := Event, key := Key,
                   numwant := NumWant, port := Port}) ->
    <<ConnId:8/binary, ?ACTION_ANNOUNCE:32, TId:32, IH:20/binary, PeerId:20/binary,
      Downloaded:64, Left:64, Uploaded:64, (event_id(Event)):32, 0:32,
      Key:32, NumWant:32, Port:16>>.

%% announce response: <action 4><transaction 4><interval 4><leechers 4>
%%                   <seeders 4><peers 6*N>
-spec parse_announce(binary(), pos_integer()) -> {ok, map()} | {error, term()}.
parse_announce(Bin, TransactionId) -> parse_announce(Bin, TransactionId, inet).

parse_announce(<<?ACTION_ERROR:32, TransactionId:32, Msg/binary>>, TransactionId, _) ->
    {error, {tracker_error, Msg}};
parse_announce(<<?ACTION_ANNOUNCE:32, TransactionId:32, Interval:32,
                 Leechers:32, Seeders:32, Peers/binary>>, TransactionId, Family) ->
    case Family of
        inet6 -> Decoded = edl_bt_tracker:peers6(Peers);
        inet when byte_size(Peers) rem 6 =:= 0 -> Decoded = {ok,compact_peers(Peers)};
        _ -> Decoded = error
    end,
    case Decoded of
        {ok,List} ->
            {ok, #{interval => Interval, leechers => Leechers, seeders => Seeders, peers => List}};
        _ -> {error, {bad_announce_response, odd_peers_length}}
    end;
parse_announce(_, _, _) ->
    {error, bad_announce_response}.

compact_peers(<<>>) ->
    [];
compact_peers(<<A:8, B:8, C:8, D:8, Port:16, Rest/binary>>) ->
    [{{A, B, C, D}, Port} | compact_peers(Rest)].
