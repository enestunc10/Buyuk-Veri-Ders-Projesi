@echo off
setlocal
pushd "%~dp0" || exit /b 1

if not exist ".venv\Scripts\activate.bat" (
    echo Proje klasorunde .venv bulunamadi. Once proje ortamini kurun.
    goto :error
)
call ".venv\Scripts\activate.bat"
if errorlevel 1 goto :error

set "SPARK_LOCAL_IP=127.0.0.1"
set "SPARK_LOCAL_HOSTNAME=localhost"
".venv\Scripts\python.exe" -m notebook
if errorlevel 1 goto :error

popd
exit /b 0

:error
echo Jupyter baslatilamadi. Yukaridaki mesaji kontrol edin.
popd
pause
exit /b 1
