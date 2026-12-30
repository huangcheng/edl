%% Static peer identities (FLEET.md 13.3). The pin binds the entire
%% self-signed leaf. The DNS SAN carries the node ID, not a dial address.
-module(edl_fleet_tls).
-include_lib("public_key/include/public_key.hrl").
-export([identity/2,opts/3,peer/2,fingerprint/1]).

identity(Dir,State) ->
    Id = edl_fleet_node:identity(State,<<"static">>),
    {ok,Pem} = file:read_file(filename:join(Dir,"node.crt")),
    [{'Certificate',Der,_}] = public_key:pem_decode(Pem),
    Id = name(Der),
    true = filelib:is_regular(filename:join(Dir,"node.key")),
    {Id,fingerprint(Der)}.

fingerprint(Der) ->
    <<"sha256:",(binary:encode_hex(crypto:hash(sha256,Der),lowercase))/binary>>.

opts(Role,Dir,Pins) ->
    Extra = case Role of
        server -> [{fail_if_no_peer_cert,true}];
        client -> [{server_name_indication,disable}]
    end,
    [binary,{active,false},{send_timeout,5000},{verify,verify_peer},{cacerts,[]},
     {versions,['tlsv1.3']},{log_level,none},
     {verify_fun,{fun check/3,Pins}},
     {certfile,filename:join(Dir,"node.crt")},{keyfile,filename:join(Dir,"node.key")}|Extra].

check(Cert,{bad_cert,selfsigned_peer},Pins) -> pinned(Cert,Pins);
check(Cert,valid_peer,Pins) -> pinned(Cert,Pins);
check(_,valid,Pins) -> {valid,Pins};
check(_,{extension,_},Pins) -> {unknown,Pins};
check(_,_,_) -> {fail,unknown_peer}.

pinned(Cert,Pins) ->
    Der = public_key:pkix_encode('OTPCertificate',Cert,otp),
    case lists:member(fingerprint(Der),Pins) andalso public_key:pkix_is_self_signed(Cert) of
        true -> {valid,Pins};
        false -> {fail,unknown_peer}
    end.

peer(S,Pins) ->
    {ok,Der} = ssl:peercert(S),
    true = lists:member(fingerprint(Der),Pins),
    name(Der).

name(Der) ->
    #'OTPCertificate'{tbsCertificate = Tbs} = public_key:pkix_decode_cert(Der,otp),
    #'OTPTBSCertificate'{extensions = Ext} = Tbs,
    [[{dNSName,Name}]] = [V || #'Extension'{extnID = ?'id-ce-subjectAltName',extnValue = V} <- Ext],
    Id = list_to_binary(Name),
    true = edl_fleet_wire:hex(Id,32),
    Id.
