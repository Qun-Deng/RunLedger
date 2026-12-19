#Requires -Version 5.1
<#
.SYNOPSIS
  Start Docker Desktop (if needed) and the local PostgreSQL 16 dev container.
.DESCRIPTION
  Container: runledger-pg16
  Host port: 55432 -> container 5432
  DB/user/password: runledger / runledger / runledger (DEV ONLY)
  Data volume: runledger_pgdata
.PARAMETER Migrate
  If the public schema is empty, apply migrations/0001_init.sql atomically.
#>
[CmdletBinding()]
param([switch]$Migrate)

$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$container = 'runledger-pg16'
$volume = 'runledger_pgdata'
$port = 55432
$proxy = 'runledger-docker-proxy'
$proxyPort = 2375

# This script manages the Docker Desktop instance itself; use the default host context even
# if the calling shell previously dot-sourced env.ps1 (which points DOCKER_HOST at the bridge).
Remove-Item Env:DOCKER_HOST -ErrorAction SilentlyContinue

function Test-DockerDaemon {
    try {
        $null = & docker info --format '{{.ServerVersion}}' 2>$null
        return ($LASTEXITCODE -eq 0)
    } catch { return $false }
}

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw 'docker CLI not found. Install/start Docker Desktop first.'
}

if (-not (Test-DockerDaemon)) {
    $desktop = 'C:\Program Files\Docker\Docker\Docker Desktop.exe'
    if (-not (Test-Path $desktop)) {
        throw 'Docker daemon is not running and Docker Desktop.exe was not found.'
    }
    Write-Host 'Starting Docker Desktop...'
    if (-not (Get-Process -Name 'Docker Desktop' -ErrorAction SilentlyContinue)) {
        Start-Process -FilePath $desktop -WindowStyle Minimized
    }
    $ok = $false
    for ($i = 0; $i -lt 50; $i++) {
        Start-Sleep -Seconds 3
        if (Test-DockerDaemon) { $ok = $true; break }
    }
    if (-not $ok) { throw 'Docker daemon did not become ready within ~150s.' }
}

$exists = (& docker ps -a --filter "name=^/${container}$" --format '{{.Names}}' 2>$null | Out-String).Trim()
if (-not $exists) {
    Write-Host "Creating container $container (postgres:16-alpine) on localhost:$port ..."
    $null = & docker volume create $volume 2>$null
    & docker run -d --name $container --restart unless-stopped -p "${port}:5432" `
        -e POSTGRES_USER=runledger -e POSTGRES_PASSWORD=runledger -e POSTGRES_DB=runledger `
        -v "${volume}:/var/lib/postgresql/data" postgres:16-alpine | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Failed to create PostgreSQL container.' }
} else {
    $running = (& docker ps --filter "name=^/${container}$" --format '{{.Names}}' 2>$null | Out-String).Trim()
    if (-not $running) {
        Write-Host "Starting existing container $container ..."
        & docker start $container | Out-Null
        if ($LASTEXITCODE -ne 0) { throw 'Failed to start PostgreSQL container.' }
    }
    & docker update --restart unless-stopped $container | Out-Null
}

$ready = $false
for ($i = 0; $i -lt 30; $i++) {
    & docker exec $container pg_isready -U runledger -d runledger 2>$null | Out-Null
    if ($LASTEXITCODE -eq 0) { $ready = $true; break }
    Start-Sleep -Seconds 1
}
if (-not $ready) { throw 'PostgreSQL container is running but not accepting connections.' }

# Testcontainers 2.0.5 looks for npipe:////./pipe/docker_engine, while modern Docker Desktop
# exposes dockerDesktopLinuxEngine. Bridge the Docker socket to localhost TCP for Tests.
$proxyExists = (& docker ps -a --filter "name=^/${proxy}$" --format '{{.Names}}' 2>$null | Out-String).Trim()
if (-not $proxyExists) {
    Write-Host "Creating local Docker API bridge $proxy on 127.0.0.1:$proxyPort (Testcontainers) ..."
    & docker run -d --name $proxy --restart unless-stopped -p "127.0.0.1:${proxyPort}:2375" `
        -v /var/run/docker.sock:/var/run/docker.sock `
        alpine/socat tcp-listen:2375,fork,reuseaddr unix-connect:/var/run/docker.sock | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Failed to create Docker API bridge container.' }
} else {
    $proxyRunning = (& docker ps --filter "name=^/${proxy}$" --format '{{.Names}}' 2>$null | Out-String).Trim()
    if (-not $proxyRunning) { & docker start $proxy | Out-Null }
    & docker update --restart unless-stopped $proxy | Out-Null
}
Start-Sleep -Milliseconds 500

if ($Migrate) {
    $tableCount = (& docker exec $container psql -U runledger -d runledger -X -Atc "select count(*) from information_schema.tables where table_schema='public';" 2>$null | Out-String).Trim()
    if ($tableCount -eq '0') {
        Write-Host 'Applying migrations/0001_init.sql atomically ...'
        Get-Content -Raw -Encoding utf8 (Join-Path $root 'migrations\0001_init.sql') |
            & docker exec -i $container psql -v ON_ERROR_STOP=1 -1 -U runledger -d runledger -X -q
        if ($LASTEXITCODE -ne 0) { throw 'Migration failed.' }
        Write-Host 'Migration applied.'
    } else {
        Write-Host "Schema already has $tableCount tables; skipping -Migrate. (Use your migration tool for later versions.)"
    }
}

Write-Host "PostgreSQL 16 ready at jdbc:postgresql://localhost:$port/runledger (user=runledger, password=runledger; dev only)" -ForegroundColor DarkGreen
Write-Host "Testcontainers Docker bridge ready at tcp://127.0.0.1:$proxyPort (localhost only)"
Write-Host "Open a psql shell: docker exec -it $container psql -U runledger -d runledger"
