@echo off
setlocal
cd /d "%~dp0"
set "PYTHONUTF8=1"
if not defined YMH421_HOME set "YMH421_HOME=%USERPROFILE%\ymh421"
if not exist "data\raw\flights_sample_3m.csv" (
  echo data\raw\flights_sample_3m.csv eksik. README.md dosyasina bakin.
  goto fail
)
set "PY=.venv\Scripts\python.exe"
if not exist "%PY%" (
  where uv >nul 2>nul
  if errorlevel 1 (
    py -3.11 -m venv .venv || goto fail
  ) else (
    uv venv --python 3.11 --seed .venv || goto fail
  )
)
"%PY%" -m pip install -r requirements.txt || goto fail
"%PY%" -m src.streaming.setup_env --install-only || goto fail
set "JAVA_HOME=%YMH421_HOME%\jdk-17"
set "PATH=%JAVA_HOME%\bin;%PATH%"
"%PY%" -m src.run_notebooks --full || goto fail
"%PY%" -m src.run_notebooks --analytics || goto fail
"%PY%" tools\verify_results.py || goto fail
"%PY%" -m src.check_mllib || goto fail
"%PY%" -m src.build_demo || goto fail
"%PY%" -m src.streaming.train || goto fail
"%PY%" -m src.streaming.setup_env --present || goto fail
exit /b 0
:fail
echo Tam analiz tamamlanamadi. Hata yukarida. Cevrimdisi ekran demo\index.html icinde.
pause
exit /b 1
