@echo off
color 0A
echo ===================================================
echo     O.I.E.M. - SIMULADOR DE SENSORES IOT
echo ===================================================
echo.
echo Activando entorno virtual de Python...
cd ..
call .\venv\Scripts\activate
echo.
cd 03_Ingesta_IoT
echo Lanzando generador de telemetria...
python simulador_bi.py
echo.
pause