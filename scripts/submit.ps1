<#
.SYNOPSIS
    Soumet un job PySpark du projet au Master Spark standalone, depuis PowerShell.

.DESCRIPTION
    Equivalent de scripts/submit.sh pour Windows : PowerShell ne sait pas
    executer un script .sh. A lancer depuis le dossier du projet (sahlpay).

.EXAMPLE
    .\scripts\submit.ps1 partie2_rdd_batch.py

.EXAMPLE
    .\scripts\submit.ps1 partie4_streaming_kafka.py --duration 60 --trigger-ms 8000
#>
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [string]$Job,

    # Tout ce qui suit est transmis tel quel au job Python.
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$Arguments
)

$ErrorActionPreference = "Stop"

# Docker n'est pas toujours dans le PATH de la session courante.
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $bin = "C:\Program Files\Docker\Docker\resources\bin"
    if (Test-Path $bin) { $env:Path += ";$bin" }
}

$conteneur = if ($env:SAHLPAY_MASTER) { $env:SAHLPAY_MASTER } else { "sahlpay-spark-master" }

# Verification explicite : un message clair vaut mieux qu'une erreur Docker.
$etat = docker inspect -f "{{.State.Running}}" $conteneur 2>$null
if ($etat -ne "true") {
    Write-Host "Le conteneur $conteneur ne tourne pas." -ForegroundColor Red
    Write-Host "Demarrez le cluster :" -ForegroundColor Yellow
    Write-Host "  docker compose up -d kafka minio spark-master spark-worker-1 spark-worker-2"
    exit 1
}

Write-Host "[submit] $Job $($Arguments -join ' ')" -ForegroundColor Cyan

# Spark ecrit ses journaux (INFO, WARN) sur la sortie d'erreur. Avec
# ErrorActionPreference a "Stop", PowerShell transforme la moindre ligne de
# stderr d'un programme natif en erreur bloquante : le job s'interromprait des
# sa premiere ligne de log. On repasse donc en "Continue" avant l'appel.
$ErrorActionPreference = "Continue"

docker exec -i $conteneur `
    /opt/spark/bin/spark-submit `
    --master spark://spark-master:7077 `
    --deploy-mode client `
    --total-executor-cores 4 `
    --executor-memory 1500m `
    --conf spark.scheduler.mode=FAIR `
    "/opt/sahlpay/jobs/$Job" @Arguments

exit $LASTEXITCODE
