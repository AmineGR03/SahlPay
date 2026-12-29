@echo off
rem ===================================================================
rem Soumet un job PySpark du projet au Master Spark standalone.
rem
rem Fonctionne depuis l'invite de commandes ET depuis PowerShell, ce que
rem ne permet pas un script .ps1 : dans l'invite, Windows ouvre un .ps1
rem avec son application associee au lieu de l'executer.
rem
rem   scripts\submit.cmd partie2_rdd_batch.py
rem   scripts\submit.cmd partie4_streaming_kafka.py --duration 60
rem ===================================================================
setlocal enabledelayedexpansion

set "JOB=%~1"
if "%JOB%"=="" (
    echo Usage : scripts\submit.cmd ^<fichier_job.py^> [options]
    exit /b 1
)
shift

rem Rassemble les options restantes en conservant les guillemets,
rem indispensables pour des valeurs comme "2 minutes".
set "ARGS="
:boucle
if "%~1"=="" goto lancer
set "ARGS=!ARGS! %1"
shift
goto boucle

:lancer
set "CONTENEUR=sahlpay-spark-master"

rem Docker n'est pas toujours dans le PATH de la session courante.
where docker >nul 2>&1 || set "PATH=%PATH%;C:\Program Files\Docker\Docker\resources\bin"

for /f "delims=" %%E in ('docker inspect -f "{{.State.Running}}" %CONTENEUR% 2^>nul') do set "ETAT=%%E"
if not "%ETAT%"=="true" (
    echo.
    echo Le conteneur %CONTENEUR% ne tourne pas.
    echo Demarrez le cluster :
    echo   docker compose up -d kafka minio spark-master spark-worker-1 spark-worker-2
    exit /b 1
)

echo [submit] %JOB%%ARGS%
docker exec -i %CONTENEUR% ^
    /opt/spark/bin/spark-submit ^
    --master spark://spark-master:7077 ^
    --deploy-mode client ^
    --total-executor-cores 4 ^
    --executor-memory 1500m ^
    --conf spark.scheduler.mode=FAIR ^
    /opt/sahlpay/jobs/%JOB%%ARGS%

rem Le code de retour doit etre lu avec l'expansion retardee : avec
rem %ERRORLEVEL%, cmd substitue la valeur connue au moment de l'analyse du
rem fichier, pas celle laissee par la commande qui precede.
set "CODE=!ERRORLEVEL!"
endlocal & exit /b %CODE%
