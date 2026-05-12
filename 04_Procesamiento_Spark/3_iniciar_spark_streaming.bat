@echo off
color 0E
echo ===================================================
echo     O.I.E.M. - SPARK STRUCTURED STREAMING
echo ===================================================
echo.
echo [1/2] Copiando script actualizado al nodo maestro...
docker cp spark_streaming.py spark-master-oiem:/opt/spark/spark_streaming.py
echo.
echo [2/2] Enviando trabajo al cluster (Spark Submit)...
docker exec -it spark-master-oiem /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 /opt/spark/spark_streaming.py
echo.
pause