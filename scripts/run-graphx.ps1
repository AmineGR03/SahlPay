<#
.SYNOPSIS
    Lance l'analyse GraphX (Scala) dans le conteneur Spark Master, depuis PowerShell.

.DESCRIPTION
    GraphX n'a pas d'API Python : le code est en Scala et s'execute via
    spark-shell, qui fournit deja un SparkContext et une SparkSession.
    Le script Scala se termine par System.exit(0), donc le shell rend la main.

.EXAMPLE
    .\scripts\run-graphx.ps1
#>
param(
    [string]$Script = "/opt/sahlpay/scala/partie6_graphx.scala",
    [string]$GraphRoot = "s3a://lake/gold/graph_analysis"
)

$ErrorActionPreference = "Stop"

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $bin = "C:\Program Files\Docker\Docker\resources\bin"
    if (Test-Path $bin) { $env:Path += ";$bin" }
}

$conteneur = if ($env:SAHLPAY_MASTER) { $env:SAHLPAY_MASTER } else { "sahlpay-spark-master" }

$etat = docker inspect -f "{{.State.Running}}" $conteneur 2>$null
if ($etat -ne "true") {
    Write-Host "Le conteneur $conteneur ne tourne pas." -ForegroundColor Red
    exit 1
}

Write-Host "[graphx] execution de $Script dans $conteneur" -ForegroundColor Cyan

# Spark ecrit ses journaux sur stderr : sans ce passage en "Continue",
# PowerShell traiterait la premiere ligne de log comme une erreur bloquante.
$ErrorActionPreference = "Continue"

docker exec -i -e GRAPH_ROOT=$GraphRoot $conteneur `
    /opt/spark/bin/spark-shell `
    --master spark://spark-master:7077 `
    --total-executor-cores 4 `
    --executor-memory 1500m `
    --conf spark.sql.shuffle.partitions=4 `
    -i $Script

exit $LASTEXITCODE
