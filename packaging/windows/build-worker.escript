#!/usr/bin/env escript
%% Run from the repository root after rebar3 release on OTP 27.
%% Only application bytecode and metadata belong in the portable package.
-mode(compile).
main([]) -> main(["_build/default/rel/edl/lib","_build/windows-worker.zip"]);
main([Lib,Output]) ->
    "27" = erlang:system_info(otp_release),
    Apps = ["cowboy","cowlib","ranch"],
    Dirs = lists:append([filelib:wildcard(filename:join([Lib,Pattern,"ebin"]))
                         || Pattern <- ["edl_*-*" | [A ++ "-*" || A <- Apps]]]),
    Files = lists:append([filelib:wildcard(filename:join(D,"*.beam")) ++
                          filelib:wildcard(filename:join(D,"*.app")) || D <- Dirs]),
    {ok,edl_windows_worker,Bin} = compile:file("packaging/windows/edl_windows_worker.erl",
                                              [binary,deterministic,report_errors,warnings_as_errors]),
    Entries = [entry("edl_windows_worker.beam",Bin) |
               [entry(filename:basename(F),read(F)) || F <- Files]],
    Map = maps:from_list(Entries),
    true = length(Entries) =:= map_size(Map),
    true = lists:all(fun(A) -> maps:is_key("ebin/" ++ A ++ ".app",Map) end,
                     Apps ++ ["edl_daemon","edl_api","edl_fleet","edl_engine"]),
    Deps = case filelib:is_dir("_build/default/lib/cowboy") of
        true -> "_build/default/lib";
        false -> "_build/prod/lib"
    end,
    Notices = [{"licenses/" ++ A ++ ".txt",read(filename:join([Deps,A,"LICENSE"]))} || A <- Apps],
    {ok,_} = zip:create(Output,Entries ++ Notices ++
                        [{"worker.config",read("apps/base/edl_daemon/config/sys.config")}]),
    %% Include just the bootstrap source in the checksum-pinned installer so
    %% already paired workers can add roots without requesting a new identity.
    [Before,After] = binary:split(read("packaging/windows/install-native.ps1"),
                                  <<"%%EDL_BOOTSTRAP%%">>,[global]),
    Installer = filename:join(filename:dirname(Output),"install-native.ps1"),
    ok = file:write_file(Installer,[Before,read("packaging/windows/edl_windows_worker.erl"),After]).
read(Path) ->
    {ok,Data} = file:read_file(Path),
    Data.
entry(Name,Bin) ->
    Data = case filename:extension(Name) of
        ".app" -> Bin;
        ".beam" ->
            {ok,{_,Stripped}} = beam_lib:strip(Bin),
            {ok,_,Chunks} = beam_lib:all_chunks(Stripped),
            {ok,Portable} = beam_lib:build_module(lists:keydelete("Line",1,Chunks)),
            Portable
    end,
    {"ebin/" ++ Name,Data}.
