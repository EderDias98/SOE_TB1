@echo off
rem Wrapper minimo do Maven: baixa o Maven 3.9.11 do Maven Central na primeira execucao
rem (em %USERPROFILE%\.m2\wrapper\dists) e repassa os argumentos. Nao precisa de Maven instalado.
setlocal
set "MVN_VERSION=3.9.11"
set "MVN_DISTS=%USERPROFILE%\.m2\wrapper\dists"
set "MVN_HOME=%MVN_DISTS%\apache-maven-%MVN_VERSION%"

if not defined JAVA_HOME (
  for /d %%d in ("%ProgramFiles%\Eclipse Adoptium\jdk-21*") do set "JAVA_HOME=%%d"
)

if not exist "%MVN_HOME%\bin\mvn.cmd" (
  echo Baixando Maven %MVN_VERSION%...
  powershell -NoProfile -ExecutionPolicy Bypass -Command ^
    "$ErrorActionPreference='Stop'; $ProgressPreference='SilentlyContinue';" ^
    "$z = Join-Path $env:TEMP 'apache-maven-%MVN_VERSION%-bin.zip';" ^
    "Invoke-WebRequest -UseBasicParsing -Uri 'https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/%MVN_VERSION%/apache-maven-%MVN_VERSION%-bin.zip' -OutFile $z;" ^
    "New-Item -ItemType Directory -Force '%MVN_DISTS%' | Out-Null;" ^
    "Expand-Archive -Force $z '%MVN_DISTS%'; Remove-Item $z"
  if errorlevel 1 exit /b 1
)

call "%MVN_HOME%\bin\mvn.cmd" -f "%~dp0pom.xml" %*
