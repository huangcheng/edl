@echo off
setlocal
rem Called by the extended relx Windows launcher after resolving ERTS.
set "ERL_LIBS=%release_root_dir%\lib"
"%bindir%\erl.exe" -boot "%rel_dir%\start_clean" -boot_var SYSTEM_LIB_DIR "%release_root_dir%\lib" -noshell -noinput -s edl_fleet_cli main -extra %*
exit /b %errorlevel%
