@echo off
REM Builds the Scala project and runs one Spark job with spark-submit.
REM Usage:   scripts\run_spark.bat <main class> [arguments]
REM Example: scripts\run_spark.bat nts.EnvCheck
REM The servers must be running (scripts\start_servers.bat).

if "%~1"=="" (
    echo Usage: scripts\run_spark.bat ^<main class^> [arguments]
    exit /b 1
)
cd /d "%~dp0.."

if "%SPARK_HOME%"=="" (
    echo SPARK_HOME is not set - run setup_windows.ps1 first.
    exit /b 1
)

if not "%NTS_SKIP_BUILD%"=="1" (
    call sbt -batch package
    if errorlevel 1 exit /b 1
)

set "CLASS=%~1"
shift
set "ARGS="
:collect
if "%~1"=="" goto run
set "ARGS=%ARGS% %1"
shift
goto collect

:run
call "%SPARK_HOME%\bin\spark-submit.cmd" ^
  --master "local[*]" ^
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 ^
  --class %CLASS% ^
  target\scala-2.13\news-to-social_2.13-0.1.0.jar%ARGS%
