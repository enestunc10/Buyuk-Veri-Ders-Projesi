@echo off
rem Sunumu acar: Java 17 ve Python ortamini bulur, gereksinimleri denetler, JupyterLab'i baslatir.
setlocal
cd /d "%~dp0"
if not defined YMH421_HOME set "YMH421_HOME=%USERPROFILE%\ymh421"
if exist "%YMH421_HOME%\jdk-17\bin\java.exe" set "JAVA_HOME=%YMH421_HOME%\jdk-17"
if exist "%YMH421_HOME%\jdk-17\bin\java.exe" set "PATH=%YMH421_HOME%\jdk-17\bin;%PATH%"
set "PYTHONUTF8=1"
set "PY=python"
if exist ".venv\Scripts\python.exe" set "PY=.venv\Scripts\python.exe"
if not exist ".venv\Scripts\python.exe" if exist "%YMH421_HOME%\venv\Scripts\python.exe" set "PY=%YMH421_HOME%\venv\Scripts\python.exe"
"%PY%" -m src.streaming.setup_env --check
if errorlevel 1 (
    echo Spark veya Kafka hazir degil. Cevrimdisi analiz aciliyor.
    start "" "%~dp0demo\index.html"
    exit /b 0
)
"%PY%" -m src.streaming.setup_env --present
pause
