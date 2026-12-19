#Requires -Version 5.1
<#
.SYNOPSIS
  RunLedger 本地开发环境变量（JDK 25 + Maven Wrapper + PostgreSQL 16 dev 连接）。
.EXAMPLE
  . .\scripts\env.ps1
  .\mvnw.cmd -version
  .\scripts\start-deps.ps1
#>
# Native tools such as `java -version` and `docker info` write to stderr; do not let Windows
# PowerShell turn those informational lines into terminating errors.
$ErrorActionPreference = 'Continue'

$script:RlRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path

function Resolve-RlJdk {
    $candidates = [System.Collections.Generic.List[string]]::new()
    if ($env:RL_JAVA_HOME) { $candidates.Add($env:RL_JAVA_HOME) }

    $userJdks = Join-Path $env:USERPROFILE '.jdks'
    $programJdks = 'C:\Program Files\Java'
    $msJdk = 'C:\Program Files\Microsoft'

    # Preferred: installed JDK 25 LTS (portable Temurin first, then others)
    $fixed = Join-Path $userJdks 'temurin-25.0.5.1'
    if (Test-Path (Join-Path $fixed 'bin\java.exe')) { $candidates.Add($fixed) }
    foreach ($base in @($userJdks, $programJdks, $msJdk)) {
        if (Test-Path $base) {
            Get-ChildItem $base -Directory -ErrorAction SilentlyContinue |
                Where-Object { $_.Name -match '(jdk|temurin|openjdk)[-_]?25' } |
                Sort-Object Name -Descending |
                ForEach-Object { $candidates.Add($_.FullName) }
        }
    }

    # Fallbacks: JDK 27 (current installed) and JDK 21 LTS
    if (Test-Path $programJdks) {
        Get-ChildItem $programJdks -Directory -ErrorAction SilentlyContinue |
            Where-Object { $_.Name -match 'jdk-2[17]' } |
            Sort-Object Name -Descending |
            ForEach-Object { $candidates.Add($_.FullName) }
    }
    if ($env:JAVA_HOME) { $candidates.Add($env:JAVA_HOME) }

    foreach ($c in ($candidates | Select-Object -Unique)) {
        if ($c -and (Test-Path (Join-Path $c 'bin\java.exe'))) {
            $v = (& (Join-Path $c 'bin\java.exe') -version 2>&1 | Out-String)
            if ($v -match 'version "(\d+)') {
                return [pscustomobject]@{ Home = (Resolve-Path $c).Path; Major = [int]$Matches[1] }
            }
        }
    }
    throw 'No JDK found. Install JDK 25 LTS (e.g. Temurin 25) and retry.'
}

$jdk = Resolve-RlJdk
$env:JAVA_HOME = $jdk.Home
$env:Path = (Join-Path $jdk.Home 'bin') + ';' + (($env:Path -split ';' | Where-Object { $_ -and ($_ -notmatch [regex]::Escape($jdk.Home)) } | Select-Object -Unique) -join ';')

# Keep Maven wrapper distribution + dependencies inside the workspace (works in sandboxed shells too).
$env:MAVEN_USER_HOME = Join-Path $script:RlRoot '.m2'
$env:RL_ROOT = $script:RlRoot

# Testcontainers 2.0.5 on Windows cannot see Docker Desktop's dockerDesktopLinuxEngine npipe.
# scripts/start-deps.ps1 runs a localhost-only socat bridge; use it for Testcontainers/Docker CLI
# unless the caller already chose a DOCKER_HOST.
$env:RL_DOCKER_HOST = 'tcp://127.0.0.1:2375'
if ([string]::IsNullOrWhiteSpace($env:DOCKER_HOST)) { $env:DOCKER_HOST = $env:RL_DOCKER_HOST }

# Dev-only PostgreSQL 16 container (localhost:55432). Never use these credentials outside local dev.
$env:RL_DB_HOST = 'localhost'
$env:RL_DB_PORT = '55432'
$env:RL_DB_NAME = 'runledger'
$env:RL_DB_USER = 'runledger'
$env:RL_DB_PASSWORD = 'runledger'
$env:SPRING_DATASOURCE_URL = "jdbc:postgresql://$($env:RL_DB_HOST):$($env:RL_DB_PORT)/$($env:RL_DB_NAME)"
$env:SPRING_DATASOURCE_USERNAME = $env:RL_DB_USER
$env:SPRING_DATASOURCE_PASSWORD = $env:RL_DB_PASSWORD
$env:PGHOST = $env:RL_DB_HOST
$env:PGPORT = $env:RL_DB_PORT
$env:PGDATABASE = $env:RL_DB_NAME
$env:PGUSER = $env:RL_DB_USER
$env:PGPASSWORD = $env:RL_DB_PASSWORD

Write-Host "RunLedger env ready: JDK $($jdk.Major) at $($jdk.Home) | MAVEN_USER_HOME=$($env:MAVEN_USER_HOME) | DB=$($env:SPRING_DATASOURCE_URL)" -ForegroundColor DarkGreen
if ($jdk.Major -ne 25) {
    Write-Warning "JDK $($jdk.Major) selected, but ADR-0011 targets JDK 25 LTS. Install Temurin 25 and re-run this script if needed."
}
