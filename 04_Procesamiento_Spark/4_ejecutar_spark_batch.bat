@echo off
color 0D
echo ===================================================
echo     O.I.E.M. - SPARK BATCH (CAPA GOLD)
echo ===================================================
echo.
echo [1/3] Copiando catalogo de espacios (Metadatos)...
cd C:\BigDataAplicado\Proyecto_final_Montilla\02_Datos
docker cp espacios_montilla.csv spark-master-oiem:/opt/spark/espacios_montilla.csv
docker cp espacios_montilla.csv spark-worker-1-oiem:/opt/spark/espacios_montilla.csv
echo.
cd C:\BigDataAplicado\Proyecto_final_Montilla\04_Procesamiento_Spark
echo.
echo [2/3] Copiando script de procesamiento Batch...
docker cp spark_batch.py spark-master-oiem:/opt/spark/spark_batch.py
echo.
echo [3/3] Lanzando calculo de Indice de Derroche e Inyeccion en PostgreSQL...
docker exec -it spark-master-oiem /opt/spark/bin/spark-submit --packages org.postgresql:postgresql:42.6.0 /opt/spark/spark_batch.py

:: Comprobador inteligente de errores
if %errorlevel% neq 0 (
    echo.
    color 0C
    echo [ERROR CRITICO] Spark ha fallado. Revisa las letras rojas de arriba.
) else (
    echo.
    color 0A
    echo [OK] Datos listos en PostgreSQL para Grafana.
)

echo.
pause