@echo off
color 0B
echo ===================================================
echo     O.I.E.M. - INICIANDO CLUSTER BIG DATA
echo ===================================================
echo.
echo Levantando contenedores Docker en segundo plano...
docker compose up -d
echo.
echo Esperando 10 segundos a que los servicios se estabilicen...
timeout /t 10 /nobreak > NUL
echo.
echo [OK] Infraestructura lista. Puedes abrir NiFi, Hadoop y Spark.
pause