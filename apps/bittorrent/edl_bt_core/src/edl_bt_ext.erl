%% BitTorrent extension protocol codecs (BEP-10, BEP-9, BEP-11).
-module(edl_bt_ext).
-export([encode_handshake/1, decode_handshake/1,
         encode_metadata_request/1, encode_metadata_data/3,
         encode_metadata_reject/1, decode_metadata/1,
         encode_pex/1, decode_pex/1]).

encode_handshake(#{m := M} = Hs) ->
    Dict = #{<<"m">> => M,
             <<"p">> => maps:get(p, Hs, 6881),
             <<"v">> => maps:get(v, Hs, <<"edl 0.1.0">>),
             <<"reqq">> => maps:get(reqq, Hs, 250),
             <<"metadata_size">> => maps:get(metadata_size, Hs, 0)},
    edl_bt_bencode:encode_bin(Dict).

decode_handshake(Bin) ->
    {ok, Dict, <<>>} = edl_bt_bencode:decode(Bin),
    {ok, #{m => maps:get(<<"m">>, Dict, #{}),
           p => maps:get(<<"p">>, Dict, 0),
           v => maps:get(<<"v">>, Dict, <<>>),
           reqq => maps:get(<<"reqq">>, Dict, 250),
           metadata_size => maps:get(<<"metadata_size">>, Dict, 0)}}.

encode_metadata_request(Piece) ->
    edl_bt_bencode:encode_bin(#{<<"msg_type">> => 0, <<"piece">> => Piece}).

encode_metadata_data(Piece, TotalSize, Data) ->
    <<(edl_bt_bencode:encode_bin(#{<<"msg_type">> => 1,
                                   <<"piece">> => Piece,
                                   <<"total_size">> => TotalSize}))/binary,
      Data/binary>>.

encode_metadata_reject(Piece) ->
    edl_bt_bencode:encode_bin(#{<<"msg_type">> => 2, <<"piece">> => Piece}).

decode_metadata(Bin) ->
    {ok, Dict, Data} = edl_bt_bencode:decode(Bin),
    {ok, maps:get(<<"msg_type">>, Dict), maps:get(<<"piece">>, Dict), Data}.

encode_pex(#{added := Added, dropped := Dropped}) ->
    Dict = #{<<"added">> => Added, <<"dropped">> => Dropped,
             <<"added.f">> => <<0:8>>},
    edl_bt_bencode:encode_bin(Dict).

decode_pex(Bin) ->
    {ok, Dict, <<>>} = edl_bt_bencode:decode(Bin),
    {ok, #{added => maps:get(<<"added">>, Dict, <<>>),
           dropped => maps:get(<<"dropped">>, Dict, <<>>),
           flags => maps:get(<<"added.f">>, Dict, <<>>)}}.
