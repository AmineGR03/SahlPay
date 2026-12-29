@echo off
rem ===================================================================
rem Lance l'analyse GraphX (Scala) dans le conteneur Spark Master.
rem
rem GraphX n'a pas d'API Python : le code est en Scala et s'execute via
rem spark-shell, qui fournit deja un SparkContext et une SparkSession.
rem Le script Scala se termine par System.exit(0), donc le shell rend la main.
rem
rem   scripts\run-graphx.cmd
rem ===================================================================
setlocal enabledelayedexpansion

set "CONTENEUR=sahlpay-spark-master"
set "SCRIPT=/opt/sahlpay/scala/partie6_graphx.scala"
if not "%~1"=="" set "SCRIPT=%~1"
if "%GRAPH_ROOT%"=="" set "GRAPH_ROOT=s3a://lake/gold/graph_analysis"

where docker >nul 2>&1 || set "PATH=%PATH%;C:\Program Files\Docker\Docker\resources\bin"

for /f "delims=" %%E in ('docker inspect -f "{{.State.Running}}" %CONTENEUR% 2^>nul') do set "ETAT=%%E"
if not "%ETAT%"=="true" (
    echo.
    echo Le conteneur %CONTENEUR% ne tourne pas.
    echo Demarrez le cluster :
    echo   docker compose up -d kafka minio spark-master spark-worker-1 spark-worker-2
    exit /b 1
)

echo [graphx] execution de %SCRIPT% dans %CONTENEUR%
docker exec -i -e GRAPH_ROOT=%GRAPH_ROOT% %CONTENEUR% ^
    /opt/spark/bin/spark-shell ^
    --master spark://spark-master:7077 ^
    --total-executor-cores 4 ^
    --executor-memory 1500m ^
    --conf spark.sql.shuffle.partitions=4 ^
    -i %SCRIPT%

set "CODE=!ERRORLEVEL!"
endlocal & exit /b %CODE%
