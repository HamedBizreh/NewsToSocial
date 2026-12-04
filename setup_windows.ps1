<#
  News-to-Social Spread Tracker - Windows setup

  Servers run in Docker (same versions for everyone, see docker-compose.yml):
    Kafka 4.4.0, Elasticsearch 9.5.6, Kibana 9.5.6 (optional)

  This script installs what runs on your own machine:
    Java 25/21/17       - uses the newest one you have (installs Temurin 21 only if none)
    Python 3.13         - project virtual environment in .venv
    Spark 4.2.0         - via pip (pyspark), Kafka connector downloaded automatically
    Hadoop winutils     - needed by Spark on Windows
  and then starts the servers with Docker.

  Requirement: Docker Desktop installed and running.

  Run from the project folder in PowerShell:
      powershell -ExecutionPolicy Bypass -File .\setup_windows.ps1

  Safe to run again: steps already done are skipped.
#>
param(
    [string]$HadoopHome = "C:\hadoop"
)

$ErrorActionPreference = "Stop"
$ProgressPreference    = "SilentlyContinue"   # makes downloads much faster in Windows PowerShell
$ProjectDir            = $PSScriptRoot

function Step($msg) { Write-Host "`n=== $msg ===" -ForegroundColor Cyan }
function Done($msg) { Write-Host "  $msg" -ForegroundColor Green }
function Info($msg) { Write-Host "  $msg" }

function Set-UserEnv($name, $value) {
    [Environment]::SetEnvironmentVariable($name, $value, "User")
    Set-Item -Path "Env:$name" -Value $value
    Info "$name = $value"
}

function Add-UserPath($dir) {
    $current = [Environment]::GetEnvironmentVariable("Path", "User")
    if (-not $current) { $current = "" }
    if (($current -split ";") -notcontains $dir) {
        [Environment]::SetEnvironmentVariable("Path", ($current.TrimEnd(";") + ";" + $dir).TrimStart(";"), "User")
        Info "Added to PATH: $dir"
    }
    $env:Path = "$dir;$env:Path"
}

function Refresh-Path {
    $env:Path = [Environment]::GetEnvironmentVariable("Path", "Machine") + ";" + [Environment]::GetEnvironmentVariable("Path", "User")
}

# Run a native program without PowerShell treating its stderr output as a fatal error
function Run-Native([scriptblock]$cmd) {
    $prev = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try { & $cmd } finally { $ErrorActionPreference = $prev }
}

function Winget-Install($id) {
    Run-Native { winget install --id $id -e --silent --accept-source-agreements --accept-package-agreements }
    Refresh-Path
}

if (-not (Get-Command winget -ErrorAction SilentlyContinue)) {
    throw "winget is not available. Install 'App Installer' from the Microsoft Store, then run this script again."
}

# ---------------------------------------------------------------- Docker
Step "Docker"
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw "Docker is not installed. Install Docker Desktop (docker.com/products/docker-desktop), start it, then run this script again."
}
Run-Native { docker info *> $null }
if ($LASTEXITCODE -ne 0) {
    throw "Docker is installed but not running. Open Docker Desktop, wait for 'Engine running', then run this script again."
}
Done "Docker is running"

# ---------------------------------------------------------------- Java (17, 21 or 25)
Step "Java for Spark (newest of 25, 21, 17)"
$SupportedJava = @(17, 21, 25)

function Get-JavaMajor($javaHome) {
    if (-not $javaHome) { return 0 }
    $exe = Join-Path $javaHome "bin\java.exe"
    if (-not (Test-Path $exe)) { return 0 }
    $out = Run-Native { & $exe -version 2>&1 } | Out-String
    if ($out -match 'version "(\d+)') { return [int]$Matches[1] }
    return 0
}

$candidates = @()
$candidates += [Environment]::GetEnvironmentVariable("JAVA_HOME", "User")
$candidates += [Environment]::GetEnvironmentVariable("JAVA_HOME", "Machine")
$javaCmd = Get-Command java -ErrorAction SilentlyContinue
if ($javaCmd) { $candidates += (Split-Path (Split-Path $javaCmd.Source -Parent) -Parent) }
foreach ($root in @("C:\Program Files\Microsoft", "C:\Program Files\Eclipse Adoptium", "C:\Program Files\Java")) {
    $candidates += (Get-ChildItem $root -Directory -ErrorAction SilentlyContinue | Where-Object { $_.Name -match "^jdk" } | Sort-Object Name -Descending | ForEach-Object { $_.FullName })
}

# Pick the newest supported Java found (25, then 21, then 17), regardless of the current JAVA_HOME,
# so every team member ends up on the same version.
$jdk = $null
$found = foreach ($c in ($candidates | Where-Object { $_ } | Select-Object -Unique)) {
    $major = Get-JavaMajor $c
    if ($SupportedJava -contains $major) { [pscustomobject]@{ Path = $c; Major = $major } }
}
if ($found) {
    $best = $found | Sort-Object Major -Descending | Select-Object -First 1
    $jdk  = $best.Path
    $others = ($found | Where-Object { $_.Path -ne $jdk } | ForEach-Object { "Java $($_.Major)" }) -join ", "
    if ($others) { Info "Also found: $others (not used)" }
}
if (-not $jdk) {
    Info "No Java 17/21/25 found - installing Temurin JDK 21..."
    Winget-Install "EclipseAdoptium.Temurin.21.JDK"
    $jdk = Get-ChildItem "C:\Program Files\Eclipse Adoptium" -Directory -ErrorAction SilentlyContinue | Where-Object { $_.Name -match "^jdk-?21" } | Select-Object -First 1 -ExpandProperty FullName
    if (-not $jdk) { throw "Java install finished but the folder was not found. Install Java 21 manually and set JAVA_HOME." }
}
Set-UserEnv "JAVA_HOME" $jdk
Done "Using Java $(Get-JavaMajor $jdk) for Spark"

# ---------------------------------------------------------------- Python 3.13
Step "Python 3.13"
$py313 = $null
try { $py313 = Run-Native { py -3.13 -c "import sys; print(sys.executable)" 2>$null } } catch {}
if (-not $py313) {
    Info "Installing Python 3.13..."
    Winget-Install "Python.Python.3.13"
    $py313 = Run-Native { py -3.13 -c "import sys; print(sys.executable)" }
    if (-not $py313) { throw "Python 3.13 installed but 'py -3.13' does not work yet. Open a new PowerShell window and run this script again." }
}
Done "Python 3.13 at $py313"

# ---------------------------------------------------------------- Hadoop winutils
Step "Hadoop winutils (for Spark on Windows)"
$hbin = "$HadoopHome\bin"
New-Item -ItemType Directory -Force -Path $hbin | Out-Null
foreach ($f in @("winutils.exe", "hadoop.dll")) {
    if (-not (Test-Path "$hbin\$f")) {
        Invoke-WebRequest "https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.6/bin/$f" -OutFile "$hbin\$f" -UseBasicParsing
        Info "Downloaded $f"
    }
}
Set-UserEnv "HADOOP_HOME" $HadoopHome
Add-UserPath $hbin
Done "winutils ready"

# ---------------------------------------------------------------- Python environment
Step "Python virtual environment"
Push-Location $ProjectDir
if (Test-Path ".venv\Scripts\python.exe") {
    $venvVer = Run-Native { & .\.venv\Scripts\python.exe -c "import sys; print(f'{sys.version_info[0]}.{sys.version_info[1]}')" }
    if ($venvVer -ne "3.13") {
        Info "Existing .venv uses Python $venvVer - recreating it with 3.13"
        Remove-Item -Recurse -Force .venv
    }
}
if (-not (Test-Path ".venv\Scripts\python.exe")) {
    Run-Native { py -3.13 -m venv .venv }
    Info "Created .venv"
}
Run-Native { & .\.venv\Scripts\python.exe -m pip install --upgrade pip --quiet }
Run-Native { & .\.venv\Scripts\python.exe -m pip install -r requirements.txt }
if ($LASTEXITCODE -ne 0) { Pop-Location; throw "pip install failed - see the messages above." }
Done "Packages installed"

# ---------------------------------------------------------------- Servers
Step "Starting Kafka and Elasticsearch in Docker (first time downloads the images)"
Run-Native { docker compose up -d }
if ($LASTEXITCODE -ne 0) { Pop-Location; throw "docker compose failed - see the messages above. Is something else using port 9092 or 9200?" }
Pop-Location
Done "Servers started"

# ---------------------------------------------------------------- Finish
Step "Setup finished"
Write-Host @"

Open a NEW terminal (so the new environment variables apply), then check everything:
    .venv\Scripts\python scripts\check_env.py --spark

Daily use:
    scripts\start_servers.bat          start Kafka + Elasticsearch
    scripts\start_servers.bat kibana   ...plus Kibana (http://localhost:5601)
    scripts\stop_servers.bat           stop them (data is kept)

"@
