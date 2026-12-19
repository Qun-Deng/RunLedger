#Requires -Version 5.1
<#
.SYNOPSIS
  Verify JDK 25, Maven Wrapper, Docker, PostgreSQL 16 and the M0 schema.
#>
$ErrorActionPreference = 'Continue'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
. (Join-Path $PSScriptRoot 'env.ps1')

$failures = 0
function Ok($msg) { Write-Host "[OK]   $msg" -ForegroundColor Green }
function Bad($msg) { Write-Host "[FAIL] $msg" -ForegroundColor Red; $script:failures++ }

Write-Host '== JDK =='
$javaExe = Join-Path $env:JAVA_HOME 'bin\java.exe'
$javaOut = (& cmd.exe /c "`"$javaExe`" -version 2>&1" | Out-String)
$javaOut.Trim() -split "`r?`n" | ForEach-Object { Write-Host "       $_" }
if ($javaOut -match 'version "25\.') { Ok "JDK 25 active ($($env:JAVA_HOME))" } else { Bad "JDK 25 not active; JAVA_HOME=$($env:JAVA_HOME)" }

Write-Host '== Maven Wrapper =='
if (Test-Path (Join-Path $root 'mvnw.cmd')) {
    $mvnOut = (& (Join-Path $root 'mvnw.cmd') -version 2>&1 | Out-String)
    $mvnOut.Trim() -split "`r?`n" | Where-Object { $_ -match 'Apache Maven|Java version' } | ForEach-Object { Write-Host "       $_" }
    if ($mvnOut -match 'Apache Maven 3\.10\.2' -and $mvnOut -match 'Java version: 25\.') { Ok 'Maven 3.10.2 via wrapper, running on Java 25' } else { Bad 'Maven wrapper check failed' }
} else { Bad 'mvnw.cmd missing at project root' }

Write-Host '== Docker / PostgreSQL 16 =='
try {
    $dockerOut = (& docker info --format 'Docker {{.ServerVersion}}' 2>&1 | Out-String).Trim()
    if ($LASTEXITCODE -eq 0) { Ok $dockerOut } else { Bad 'Docker daemon is not running (run .\scripts\start-deps.ps1)' }
} catch { Bad 'docker CLI not available' }

$container = 'runledger-pg16'
$running = try { (& docker ps --filter "name=^/${container}$" --format '{{.Names}}' 2>$null | Out-String).Trim() } catch { '' }
if ($running -eq $container) {
    Ok "container $container is running"
    $version = (& docker exec $container psql -U runledger -d runledger -X -Atc 'select version();' 2>$null | Out-String).Trim()
    Write-Host "       $version"
    $tableCount = (& docker exec $container psql -U runledger -d runledger -X -Atc "select count(*) from information_schema.tables where table_schema='public';" 2>$null | Out-String).Trim()
    if ($tableCount -eq '17') { Ok 'M0 schema present (17 tables)' } else { Bad "Expected 17 M0 tables, found '$tableCount' (run .\scripts\start-deps.ps1 -Migrate on an empty DB)" }
} else { Bad "container $container is not running (run .\scripts\start-deps.ps1)" }

Write-Host ''
if ($failures -eq 0) { Write-Host 'Environment check passed.' -ForegroundColor Green; exit 0 }
Write-Host "Environment check failed: $failures issue(s)." -ForegroundColor Red
exit 1
