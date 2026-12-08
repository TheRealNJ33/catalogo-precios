@echo off
setlocal
set PYTHONUTF8=1
cd /d "%~dp0"
if not exist ".venv\Scripts\python.exe" (
  echo No se encontro .venv. Siga primero las instrucciones de instalacion.
  pause
  exit /b 1
)

echo Tandas de Vidri (de mayor a menor prioridad):
.venv\Scripts\python.exe tandas_vidri.py
echo.
set /p TANDA=Numero de tanda a correr: 

for /f "tokens=1,2,3" %%a in ('.venv\Scripts\python.exe tandas_vidri.py %TANDA%') do (
  set INICIO=%%a
  set FIN=%%b
  set CANTIDAD=%%c
)
if not defined INICIO (
  echo Tanda no valida.
  pause
  exit /b 1
)

for /f "usebackq delims=" %%i in (`.venv\Scripts\python.exe -c "import datetime as d; x=d.datetime.now(d.timezone(d.timedelta(hours=-6))).isocalendar(); print(f'tanda-{x[0]}-W{x[1]:02d}-%TANDA%')"`) do set CORRIDA=%%i

echo.
echo Corrida: %CORRIDA%  (categorias %INICIO% a %FIN%, %CANTIDAD% en total)
echo Si ya la habia empezado, se reanuda donde quedo.
set /p SUPABASE_DB_PASSWORD=Contrasena de Supabase: 
cls

set INTENTO=0
:CORRER
set /a INTENTO+=1
set REANUDAR=
if exist "datos\%CORRIDA%" set REANUDAR=--reanudar
.venv\Scripts\python.exe ejecutar_nube.py --proveedor vidri --run-id %CORRIDA% --inicio %INICIO% --fin %FIN% --guardar --minutos-maximos 315 %REANUDAR%
set CODIGO=%ERRORLEVEL%
if "%CODIGO%"=="2" if %INTENTO% LSS 6 (
  echo.
  echo Quedaron categorias pendientes. Reintentando en 60 segundos... ^(intento %INTENTO% de 6^)
  timeout /t 60 /nobreak >nul
  goto CORRER
)

echo.
if exist "datos\%CORRIDA%\vidri\resumen.json" type "datos\%CORRIDA%\vidri\resumen.json"
echo.
if "%CODIGO%"=="0" (
  echo TERMINO BIEN: la tanda %TANDA% quedo guardada en la base de datos.
) else (
  echo REVISAR: codigo de salida %CODIGO%. Puede volver a ejecutar este archivo con la misma tanda para reanudar.
)
pause
