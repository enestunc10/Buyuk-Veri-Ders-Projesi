@echo off
setlocal
pushd "%~dp0" || exit /b 1
py -3.11 -m venv .venv || goto :fail
.\.venv\Scripts\python.exe -m pip install -r requirements.txt || goto :fail
.\.venv\Scripts\python.exe -m ipykernel install --user --name ymh421-spark --display-name "Python 3.11 (YMH421 Spark)" || goto :fail
echo Kurulum tamamlandi.
popd
pause
exit /b 0

:fail
echo Kurulum tamamlanamadi. Yukaridaki hatayi kontrol edin.
popd
pause
exit /b 1
