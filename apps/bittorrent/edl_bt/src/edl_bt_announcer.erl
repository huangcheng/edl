%% Tracker client I/O: performs HTTP(S) (BEP-3) and UDP (BEP-15) announces.
%% Codecs live in edl_bt_core (edl_bt_tracker / edl_bt_udp); this module only does
%% sockets, timeouts and scheme dispatch.
-module(edl_bt_announcer).

-export([announce/2]).

%% Params keys: info_hash, peer_id, port, uploaded, downloaded, left,
%% event (started|stopped|completed|none), key, numwant, compact.
-spec announce(binary(), map()) -> {ok, map()} | {error, term()}.
announce(Url, #{info_hash := _IH, peer_id := _PeerId} = Params) ->
    case scheme(Url) of
        <<"http">> -> http_announce(Url, Params);
        <<"https">> -> http_announce(Url, Params);
        <<"udp">> -> udp_announce(Url, Params);
        Other -> {error, {unsupported_scheme, Other}}
    end.

scheme(Url) ->
    case binary:split(Url, <<":">>) of
        [S, _] -> S;
        _ -> <<>>
    end.

%%-----------------------------------------------------------------------------
%% HTTP(S) trackers
%%-----------------------------------------------------------------------------

http_announce(Url, Params0) ->
    Keys = [info_hash, peer_id, port, uploaded, downloaded, left, event, key, numwant, compact],
    Params = case Params0 of
        #{event := none} -> maps:remove(event, Params0);
        _ -> Params0
    end,
    Query = maps:with(Keys, Params#{compact => true}),
    Full = edl_bt_tracker:announce_url(Url, Query),
    %% plain-http trackers need no TLS policy; HTTPS ones fail closed
    %% without a CA store instead of running unverified
    Tls = case scheme(Url) of
              <<"https">> ->
                  case edl_tls:opts() of
                      {ok, TlsOpts} -> {ok, [{ssl, TlsOpts}]};
                      {error, no_ca_store} -> {error, no_ca_store}
                  end;
              _ ->
                  {ok, []}
          end,
    case Tls of
        {ok, SslOpts} ->
            HTTPOpts = [{timeout, 15000}, {connect_timeout, 10000} | SslOpts],
            case httpc:request(get, {binary_to_list(Full), []}, HTTPOpts, [{body_format, binary}]) of
                {ok, {{_, 200, _}, _Headers, Body}} ->
                    edl_bt_tracker:parse_response(Body);
                {ok, {{_, Code, _}, _Headers, _Body}} ->
                    {error, {http_status, Code}};
                {error, Reason} ->
                    {error, {http_error, Reason}}
            end;
        {error, no_ca_store} ->
            {error, {http_error, no_ca_store}}
    end.

%%-----------------------------------------------------------------------------
%% UDP trackers (BEP-15)
%%-----------------------------------------------------------------------------

%% BEP-15 uses 15 * 2^n seconds. Deliberately cap each phase at 59 s
%% to try at 0, 15 and 45 s without stalling discovery on a dead tracker.
%% Each announce gets a fresh connection ID. A longer ladder would need
%% to reconnect before sending with an ID aged 60 s on the client.
-define(UDP_SCHEDULE, {15000, 59000}).
-define(UDP_TRIES, 8).

-ifdef(TEST).
udp_schedule(Params) -> maps:get(udp_schedule, Params, ?UDP_SCHEDULE).
-else.
udp_schedule(_) -> ?UDP_SCHEDULE.
-endif.

udp_announce(Url, Params) ->
    case uri_string:parse(Url) of
        #{host := Host, port := Port} when is_binary(Host), is_integer(Port), Port > 0 ->
            udp_exchange(binary_to_list(Host), Port, Params);
        _ ->
            {error, {bad_udp_url, Url}}
    end.

udp_exchange(Host, Port, Params) ->
    %% Some resolvers map an IPv6 loopback literal to IPv4 when asked
    %% for an A record. Preserve literal families before resolving names.
    case inet:parse_address(Host) of
        {ok, Ip} when tuple_size(Ip) =:= 8 -> udp_socket(inet6, Ip, Port, Params);
        {ok, Ip} -> udp_socket(inet, Ip, Port, Params);
        _ -> udp_resolve(Host, Port, Params)
    end.

udp_resolve(Host, Port, Params) ->
    case inet:getaddr(Host, inet) of
        {ok, Ip} -> udp_socket(inet, Ip, Port, Params);
        _ ->
            case inet:getaddr(Host, inet6) of
                {ok, Ip6} -> udp_socket(inet6, Ip6, Port, Params);
                Error -> Error
            end
    end.

udp_socket(Family, Host, Port, Params) ->
    case gen_udp:open(0, [Family, binary, {active, false}]) of
        {ok, Sock} ->
            try
                udp_connect(Sock, Host, Port, Params)
            after
                gen_udp:close(Sock)
            end;
        {error, Reason} ->
            {error, {udp_open, Reason}}
    end.

udp_connect(Sock, Host, Port, Params) ->
    TId = transaction_id(),
    Request = edl_bt_udp:connect_request(TId),
    case udp_request({Sock, Host, Port}, Request, TId, fun edl_bt_udp:parse_connect/2,
                     udp_schedule(Params)) of
        {ok, ConnId} -> udp_send_announce(Sock, Host, Port, ConnId, Params);
        {error, _} = Err -> Err
    end.

udp_send_announce(Sock, Host, Port, ConnId, Params) ->
    TId = transaction_id(),
    Req = maps:merge(Params, #{connection_id => ConnId, transaction_id => TId}),
    Family = case tuple_size(Host) of 8 -> inet6; _ -> inet end,
    Parse = fun(Bin, Id) -> edl_bt_udp:parse_announce(Bin, Id, Family) end,
    udp_request({Sock, Host, Port}, edl_bt_udp:announce_request(Req), TId, Parse,
                udp_schedule(Params)).

transaction_id() ->
    rand:uniform(16#7FFFFFFF).

%% Keep the encoded request and transaction ID stable for late replies.
udp_request({Sock, Host, Port}, Request, TId, Parse, {Base, Budget}) ->
    Send = fun() -> gen_udp:send(Sock, Host, Port, Request) end,
    Deadline = erlang:monotonic_time(millisecond) + Budget,
    udp_try(Send, Sock, TId, Parse, Base, Deadline, ?UDP_TRIES).

udp_try(Send, Sock, TId, Parse, Wait, Deadline, Tries) ->
    Now = erlang:monotonic_time(millisecond),
    case Tries > 0 andalso Now < Deadline andalso Send() of
        false -> {error, timeout};
        {error, Reason} -> {error, {udp_send, Reason}};
        ok ->
            case recv_loop(Sock, TId, min(Now + Wait, Deadline), Parse) of
                {error, timeout} ->
                    udp_try(Send, Sock, TId, Parse, Wait * 2, Deadline, Tries - 1);
                Result -> Result
            end
    end.

recv_loop(Sock, TransactionId, Deadline, Parse) ->
    Now = erlang:monotonic_time(millisecond),
    case Now >= Deadline of
        true ->
            {error, timeout};
        false ->
            case gen_udp:recv(Sock, 0, Deadline - Now) of
                {ok, {_Addr, _Port, Packet}} ->
                    case Parse(Packet, TransactionId) of
                        {ok, Result} -> {ok, Result};
                        {error, {tracker_error, _}} = Err -> Err;
                        {error, _} -> recv_loop(Sock, TransactionId, Deadline, Parse)
                    end;
                {error, Reason} ->
                    {error, Reason}
            end
    end.
