%% BitTorrent extension protocol codecs (BEP-10, BEP-9, BEP-11).
%%
%% Every payload decoded here arrives from a remote peer, so the decoders
%% return {error, Reason} on anything but the exact expected shape (a
%% bencoded dictionary with typed fields, no trailing bytes unless the
%% message carries raw data) instead of raising.
-module(edl_bt_ext).
-export([encode_handshake/1, decode_handshake/1,
         encode_metadata_request/1, encode_metadata_data/3,
         encode_metadata_reject/1, decode_metadata/1,
         encode_pex/1, decode_pex/1,
         metadata_pieces/1, metadata_piece/2]).

%% BEP-9 splits the metadata (the raw bencoded `info` dict) into 16 KiB
%% pieces; the last one may be shorter.
-define(METADATA_PIECE, 16384).
-define(MAX_METADATA, (4 bsl 20)).

-spec metadata_pieces(pos_integer()) -> pos_integer().
metadata_pieces(Size) when is_integer(Size), Size > 0, Size =< ?MAX_METADATA ->
    (Size + ?METADATA_PIECE - 1) div ?METADATA_PIECE.

%% {Offset, Length} of piece N inside a metadata of Size bytes.
-spec metadata_piece(pos_integer(), non_neg_integer()) -> {non_neg_integer(), pos_integer()}.
metadata_piece(Size, N) when is_integer(Size), Size > 0, Size =< ?MAX_METADATA,
                             is_integer(N), N >= 0, N * ?METADATA_PIECE < Size ->
    Offset = N * ?METADATA_PIECE,
    {Offset, erlang:min(?METADATA_PIECE, Size - Offset)}.

-type error() :: {error, term()}.

encode_handshake(#{m := M} = Hs) ->
    Dict = #{<<"m">> => M,
             <<"p">> => maps:get(p, Hs, 6881),
             <<"v">> => maps:get(v, Hs, <<"edl 0.1.0">>),
             <<"reqq">> => maps:get(reqq, Hs, 250),
             <<"metadata_size">> => maps:get(metadata_size, Hs, 0)},
    edl_bt_bencode:encode_bin(Dict).

-spec decode_handshake(binary()) -> {ok, map()} | error().
decode_handshake(Bin) ->
    case decode_dict(Bin, <<>>) of
        {ok, Dict, <<>>} ->
            %% "m" is mandatory (BEP-10); the rest are optional
            fields(Dict, [{m, fun m_map/1, required},
                          {p, fun int_field/1, 0},
                          {v, fun bin_field/1, <<>>},
                          {reqq, fun int_field/1, 250},
                          {metadata_size, fun int_field/1, 0}], #{});
        Other ->
            Other
    end.

encode_metadata_request(Piece) ->
    edl_bt_bencode:encode_bin(#{<<"msg_type">> => 0, <<"piece">> => Piece}).

encode_metadata_data(Piece, TotalSize, Data) ->
    <<(edl_bt_bencode:encode_bin(#{<<"msg_type">> => 1,
                                   <<"piece">> => Piece,
                                   <<"total_size">> => TotalSize}))/binary,
      Data/binary>>.

encode_metadata_reject(Piece) ->
    edl_bt_bencode:encode_bin(#{<<"msg_type">> => 2, <<"piece">> => Piece}).

%% BEP-9 metadata message: {ok, MsgType, Piece, TotalSize, RawData};
%% 0 = request, 1 = data (total_size and the raw bytes follow the
%% dictionary), 2 = reject. TotalSize is undefined unless the message is
%% data; RawData is empty unless it is data.
-spec decode_metadata(binary()) -> {ok, 0 | 1 | 2, non_neg_integer(),
                                     non_neg_integer() | undefined, binary()} | error().
decode_metadata(Bin) ->
    case decode_dict(Bin, tail) of
        {ok, Dict, Data} ->
            case {field(Dict, <<"msg_type">>, fun int_field/1),
                  field(Dict, <<"piece">>, fun int_field/1),
                  field(Dict, <<"total_size">>, fun int_field/1, undefined)} of
                {{ok, 1}, {ok, Piece}, {ok, TotalSize}} when is_integer(TotalSize) ->
                    {ok, 1, Piece, TotalSize, Data};
                {{ok, 1}, {ok, _Piece}, Err} when element(1, Err) =:= error ->
                    %% data without a usable total_size
                    Err;
                {{ok, MsgType}, {ok, Piece}, _} when MsgType =:= 0; MsgType =:= 2 ->
                    {ok, MsgType, Piece, undefined, Data};
                {{ok, _}, {ok, _}, _} ->
                    {error, {bad_ext, <<"msg_type">>, maps:get(<<"msg_type">>, Dict)}};
                {Err, _, _} when element(1, Err) =:= error -> Err;
                {_, Err, _} when element(1, Err) =:= error -> Err
            end;
        _ ->
            {error, {bad_ext, metadata, Bin}}
    end.

%% BEP-11 PEX: one flag byte per 6-byte compact peer in `added` (flags
%% default to 0: 0x01 prefers encryption, 0x02 is a seed, 0x04 uTP,
%% 0x08 ut_holepunch, 0x10 reached by an outgoing connection).
encode_pex(#{added := Added} = Pex) when byte_size(Added) rem 6 =:= 0 ->
    Flags = maps:get(flags, Pex, binary:copy(<<0>>, byte_size(Added) div 6)),
    byte_size(Flags) =:= byte_size(Added) div 6 orelse erlang:error({bad_flags, Flags}),
    Dict = #{<<"added">> => Added,
             <<"dropped">> => maps:get(dropped, Pex, <<>>),
             <<"added.f">> => Flags},
    Added6 = maps:get(added6, Pex, <<>>),
    Dropped6 = maps:get(dropped6, Pex, <<>>),
    Flags6 = maps:get(flags6, Pex, binary:copy(<<0>>, byte_size(Added6) div 18)),
    true = (byte_size(Added6) rem 18 =:= 0 andalso byte_size(Dropped6) rem 18 =:= 0
            andalso byte_size(Flags6) =:= byte_size(Added6) div 18),
    Both = case {Added6,Dropped6} of
               {<<>>,<<>>} -> Dict;
               _ -> Dict#{<<"added6">> => Added6, <<"added6.f">> => Flags6,
                           <<"dropped6">> => Dropped6}
           end,
    edl_bt_bencode:encode_bin(Both).

-spec decode_pex(binary()) -> {ok, map()} | error().
decode_pex(Bin) ->
    case decode_dict(Bin, <<>>) of
        {ok, Dict, <<>>} ->
            Fields = [{added, fun compact_field/1, <<>>},
                      {dropped, fun compact_field/1, <<>>},
                      {added6, fun compact6_field/1, <<>>},
                      {dropped6, fun compact6_field/1, <<>>},
                      {flags6, fun optional_flags/1, undefined, <<"added6.f">>},
                      {flags, fun optional_flags/1, undefined, <<"added.f">>}],
            case fields(Dict, Fields, #{}) of
                {ok, #{added := Added, flags := Flags, added6 := Added6, flags6 := Flags6} = Pex} ->
                    N = byte_size(Added) div 6,
                    N6 = byte_size(Added6) div 18,
                    case {Flags, Flags6} of
                        {F,_} when is_binary(F), byte_size(F) =/= N ->
                            {error, {bad_ext, <<"added.f">>, Flags}};
                        {_,F} when is_binary(F), byte_size(F) =/= N6 ->
                            {error, {bad_ext, <<"added6.f">>, Flags6}};
                        _ -> {ok, Pex#{flags := flags(Flags,N), flags6 := flags(Flags6,N6)}}
                    end;
                Err ->
                    Err
            end;
        _ ->
            {error, {bad_ext, pex, Bin}}
    end.

%%-----------------------------------------------------------------------------
%% Internal
%%-----------------------------------------------------------------------------

decode_dict(Bin, Tail) ->
    case edl_bt_bencode:decode(Bin) of
        {ok, Dict, Rest} when is_map(Dict), Tail =:= tail ->
            {ok, Dict, Rest};
        {ok, Dict, <<>>} when is_map(Dict), Tail =:= <<>> ->
            {ok, Dict, <<>>};
        {ok, _, _} ->
            {error, {bad_ext, not_a_single_dict, Bin}};
        {error, Reason} ->
            {error, {bad_ext, Reason, Bin}}
    end.

fields(_Dict, [], Acc) ->
    {ok, Acc};
fields(Dict, [{Key, Fun, Default} | Rest], Acc) ->
    case field(Dict, atom_to_binary(Key), Fun, Default) of
        {ok, Value} -> fields(Dict, Rest, Acc#{Key => Value});
        {error, _} = Err -> Err
    end;
fields(Dict, [{Key, Fun, Default, Name} | Rest], Acc) ->
    case field(Dict, Name, Fun, Default) of
        {ok, Value} -> fields(Dict, Rest, Acc#{Key => Value});
        {error, _} = Err -> Err
    end.

field(Dict, Name, Fun) ->
    field(Dict, Name, Fun, required).

field(Dict, Name, _Fun, required) when not is_map_key(Name, Dict) ->
    {error, {bad_ext, missing, Name}};
field(Dict, Name, Fun, Default) ->
    Fun(maps:get(Name, Dict, Default)).

m_map(M) when is_map(M) ->
    case maps:fold(fun(K, V, Acc) ->
                          case is_binary(K) andalso is_integer(V) andalso V >= 0 andalso V =< 255 of
                              true -> Acc;
                              false -> {error, {bad_ext, <<"m">>, {K, V}}}
                          end
                  end, ok, M) of
        ok -> {ok, M};
        Err -> Err
    end;
m_map(Other) ->
    {error, {bad_ext, <<"m">>, Other}}.

int_field(V) when is_integer(V), V >= 0 -> {ok, V};
int_field(Other) -> {error, {bad_ext, integer, Other}}.

bin_field(V) when is_binary(V) -> {ok, V};
bin_field(Other) -> {error, {bad_ext, binary, Other}}.

%% compact peer lists are 6 (IPv4) or 18 (IPv6) bytes per entry
compact_field(V) when is_binary(V), byte_size(V) rem 6 =:= 0 -> {ok, V};
compact_field(Other) -> {error, {bad_ext, compact_peers, Other}}.

optional_flags(undefined) -> {ok,undefined};
optional_flags(Bin) -> bin_field(Bin).

flags(undefined,N) -> binary:copy(<<0>>,N);
flags(F,_) -> F.

compact6_field(V) when is_binary(V), byte_size(V) rem 18 =:= 0 -> {ok,V};
compact6_field(Other) -> {error,{bad_ext,compact_peers6,Other}}.
