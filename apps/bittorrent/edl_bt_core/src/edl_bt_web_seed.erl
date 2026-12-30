%% BEP-19 addresses files. BEP-17 addresses torrent pieces and has
%% a separate metainfo key. Both preserve an existing query string.
-module(edl_bt_web_seed).
-export([parse/1, requests/3]).

parse(Top) ->
    GetRight = case maps:get(<<"url-list">>, Top, []) of
                   U when is_binary(U) -> [U];
                   L -> L
               end,
    Hoffman = case maps:get(<<"info">>, Top, #{}) of
                  #{<<"length">> := _} -> maps:get(<<"httpseeds">>, Top, []);
                  _ -> []
              end,
    lists:sublist(lists:uniq(seeds(file, GetRight) ++ seeds(piece, Hoffman)), 64).

seeds(Kind, List) when is_list(List) ->
    [{Kind, U} || U <- lists:sublist(List, 64), valid(U)];
seeds(_, _) -> [].

valid(U) when is_binary(U), byte_size(U) =< 4096 ->
    try uri_string:parse(U) of
        #{scheme := Scheme, host := Host} = Parsed when Host =/= <<>> ->
            lists:member(string:lowercase(Scheme), [<<"http">>,<<"https">>])
            andalso not maps:is_key(userinfo, Parsed) andalso not maps:is_key(fragment, Parsed)
            andalso binary:match(U, [<<"\r">>,<<"\n">>,<<0>>]) =:= nomatch;
        _ -> false
    catch _:_ -> false end;
valid(_) -> false.

requests({piece, Url}, #{info_hash := Hash} = MI, I) ->
    [{edl_bt_tracker:announce_url(Url, #{info_hash => Hash, piece => I}),
      whole, edl_bt_metainfo:piece_size(MI,I)}];
requests({file, Url}, #{files := Files, name := Name, piece_length := PL} = MI, I) ->
    Start = I * PL,
    End = Start + edl_bt_metainfo:piece_size(MI,I),
    Pads = maps:get(padding, MI, #{}),
    [begin
         From = max(Start, Off) - Off,
         N = min(End, Off + Len) - Off - From,
         case maps:is_key(K,Pads) of
             true -> {padding,N};
             false -> {file_url(Url,Name,Path), {From,Len}, N}
         end
     end || {K,{Path,Len,Off}} <- lists:enumerate(0,Files),
            Len > 0, Off < End, Off + Len > Start].

file_url(Url, Name, Path) ->
    #{path := Base} = Parts = uri_string:parse(Url),
    Components = case Base =:= <<>> orelse binary:last(Base) =:= $/ of
                     true -> [Name | Path];
                     false -> Path
                 end,
    case Components of
        [] -> Url;
        _ ->
            Sep = case Base =/= <<>> andalso binary:last(Base) =:= $/ of
                      true -> <<>>;
                      false -> <<"/">>
                  end,
            Tail = lists:join($/, [uri_string:quote(C) || C <- Components]),
            uri_string:recompose(Parts#{path := iolist_to_binary([Base,Sep,Tail])})
    end.
