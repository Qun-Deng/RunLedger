$ErrorActionPreference = "Stop"
& "$PSScriptRoot\start-deps.ps1"
. "$PSScriptRoot\env.ps1"

Write-Host "Compiling test classes and building test classpath..."
& "$PSScriptRoot\..\mvnw.cmd" -B -ntp test-compile dependency:build-classpath "-Dmdep.includeScope=test" "-Dmdep.outputFile=target/test-cp.txt"
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$env:CLASSPATH = "target\test-classes;target\classes;" + (Get-Content -Raw -Encoding UTF8 target\test-cp.txt).Trim()
& "$env:JAVA_HOME\bin\java.exe" -XX:+UseZGC -Xms256m -Xmx512m com.runledger.bench.RunLedgerBenchmark
exit $LASTEXITCODE
