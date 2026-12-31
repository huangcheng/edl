@echo off
setlocal
rem Called by the extended relx Windows launcher after resolving ERTS.
set "ERL_LIBS=%release_root_dir%\lib"
"%bindir%\erl.exe" -boot "%rel_dir%\start_clean" -boot_var SYSTEM_LIB_DIR "%release_root_dir%\lib" -noshell -noinput -s edl_fleet_cli main -extra %*
rem A relx extension runs through CALL inside a parenthesized block.
rem Set both the process exit code and the caller's batch errorlevel.
if errorlevel 1 (
    "%ComSpec%" /d /c exit 1
    exit /b 1
)
exit /b 0
