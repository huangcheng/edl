%% One path-safety rule for every name that becomes a filesystem path
%% component inside a download directory: metainfo `name` and `path`
%% elements, names derived from URLs, and the user-supplied `filename`
%% option. Every protocol calls the same predicate, so no handler carries
%% its own variant of the rule.
%%
%% Besides the portable rules (no ".", "..", separators or NUL, at most
%% 255 bytes -- NAME_MAX, so a long name fails here instead of inside the
%% filesystem or being silently truncated) the predicate rejects names
%% that denote something else on Windows, a supported target: reserved
%% device names (NUL, CON, COM1, ...), the alternate-data-stream
%% separator ":" and trailing dots or spaces, which the filesystem strips.
-module(edl_path).

-export([safe_name/1, valid_component/1, host_directory/1]).

-define(WINDOWS_DEVICES,
    #{<<"AUX">> => true, <<"CON">> => true, <<"NUL">> => true, <<"PRN">> => true,
      <<"COM1">> => true, <<"COM2">> => true, <<"COM3">> => true, <<"COM4">> => true,
      <<"COM5">> => true, <<"COM6">> => true, <<"COM7">> => true, <<"COM8">> => true,
      <<"COM9">> => true, <<"LPT1">> => true, <<"LPT2">> => true, <<"LPT3">> => true,
      <<"LPT4">> => true, <<"LPT5">> => true, <<"LPT6">> => true, <<"LPT7">> => true,
      <<"LPT8">> => true, <<"LPT9">> => true}).

%% Only ordinary absolute filesystem paths. Reject Windows device paths,
%% alternate data streams and UNC paths before any filesystem operation.
host_directory(Path) when is_binary(Path), byte_size(Path) > 0, byte_size(Path) =< 4096 ->
    case {os:type(),Path} of
        {{win32,_},<<Letter,$:,Sep,_/binary>>} when
          ((Letter >= $a andalso Letter =< $z) orelse (Letter >= $A andalso Letter =< $Z)),
          (Sep =:= $/ orelse Sep =:= 92) ->
            lists:all(fun valid_component/1,tl(filename:split(Path)));
        {{unix,_},<<$/, _/binary>>} ->
            binary:match(Path,<<0>>) =:= nomatch andalso
                not lists:member(<<"..">>,filename:split(Path));
        _ -> false
    end;
host_directory(_) -> false.

-spec valid_component(binary()) -> boolean().
-define(MAX_COMPONENT, 255).  %% NAME_MAX on common filesystems

valid_component(C) when is_binary(C), byte_size(C) > 0, byte_size(C) =< ?MAX_COMPONENT ->
    (not lists:member(C, [<<".">>, <<"..">>]))
        andalso (not contains_any(C, [$/, $\\, 0, $:]))
        andalso (not windows_device_name(C))
        andalso (not trailing_dot_or_space(C));
valid_component(_) ->
    false.

%% Error-tuple form of valid_component/1 for callers that fall back to a
%% default name.
-spec safe_name(binary()) -> {ok, binary()} | {error, invalid_name}.
safe_name(Name) ->
    case valid_component(Name) of
        true -> {ok, Name};
        false -> {error, invalid_name}
    end.

contains_any(Bin, Chars) ->
    lists:any(fun(C) -> binary:match(Bin, <<C>>) =/= nomatch end, Chars).

windows_device_name(C) ->
    %% names are arbitrary bytes (torrents carry non-UTF-8), so fold ASCII
    %% letters by hand instead of string:uppercase/1
    [Stem | _] = binary:split(C, <<".">>),
    Upper = << <<(if Char >= $a, Char =< $z -> Char - ($a - $A); true -> Char end)>> || <<Char>> <= Stem >>,
    maps:is_key(Upper, ?WINDOWS_DEVICES).

trailing_dot_or_space(C) ->
    Last = binary:last(C),
    Last =:= $. orelse Last =:= $\s.
