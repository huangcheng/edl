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
    case gen_udp:send(Sock, Host, Port, edl_bt_udp:connect_request(TId)) of
        ok ->
            case recv_matching(Sock, TId, 8000, fun edl_bt_udp:parse_connect/2) of
                {ok, ConnId} ->
                    udp_send_announce(Sock, Host, Port, ConnId, Params);
                {error, _Reason} = Err ->
                    Err
            end;
        {error, Reason} ->
            {error, {udp_send, Reason}}
    end.

udp_send_announce(Sock, Host, Port, ConnId, Params) ->
    TId = transaction_id(),
    Req = maps:merge(Params, #{connection_id => ConnId, transaction_id => TId}),
    case gen_udp:send(Sock, Host, Port, edl_bt_udp:announce_request(Req)) of
        ok ->
            Family = case tuple_size(Host) of 8 -> inet6; _ -> inet end,
            recv_matching(Sock, TId, 8000,
                          fun(Bin,Id) -> edl_bt_udp:parse_announce(Bin, Id, Family) end);
        {error, Reason} ->
            {error, {udp_send, Reason}}
    end.

transaction_id() ->
    rand:uniform(16#7FFFFFFF).

%% Receive packets until one matches TransactionId or Timeout (ms) passes.
recv_matching(Sock, TransactionId, Timeout, Parse) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    recv_loop(Sock, TransactionId, Deadline, Parse).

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
