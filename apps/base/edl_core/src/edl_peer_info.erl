%% On-demand display fields. Never serialize the transport endpoint, raw
%% handshakes, peer IDs, user hashes or private Fleet connection metadata.
-module(edl_peer_info).
-export([ip/1, client/1, valid_ip/1]).

ip({IP,_}) when is_tuple(IP) ->
    case inet:ntoa(IP) of
        Text when is_list(Text) -> list_to_binary(Text);
        _ -> null
    end;
ip(_) -> null.

valid_ip(null) -> true;
valid_ip(B) when is_binary(B),byte_size(B)>0,byte_size(B)=<45 ->
    case inet:parse_strict_address(binary_to_list(B)) of
        {ok,_} -> true;
        _ -> false
    end;
valid_ip(_) -> false.

%% Remote client names are untrusted UTF-8. Reject controls and direction
%% overrides, and avoid retaining a slice of a much larger wire packet.
client(B) when is_binary(B),byte_size(B)>0,byte_size(B)=<64 ->
    try re:run(B,<<"^[^\\p{C}\\p{Zl}\\p{Zp}]+\\z">>,[unicode,{capture,none}]) of
        match ->
            case string:trim(B) of
                <<>> -> null;
                Text -> binary:copy(Text)
            end;
        _ -> null
    catch error:badarg -> null end;
client(_) -> null.
