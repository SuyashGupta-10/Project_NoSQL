# Builds mapreduce/build/logetl-mr.jar (Java 8 bytecode, matching the cluster's JRE 1.8).
# Requirements: a JDK 9+ on PATH (for --release 8) and the docker compose stack running,
# because the Hadoop client jars needed for compilation are copied out of the namenode container.
$ErrorActionPreference = "Stop"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
$lib = Join-Path $here "lib"
$build = Join-Path $here "build"
$classes = Join-Path $build "classes"

New-Item -ItemType Directory -Force $lib, $classes | Out-Null
$jars = @(
    "/opt/hadoop/share/hadoop/common/hadoop-common-3.3.6.jar",
    "/opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-client-core-3.3.6.jar"
)
foreach ($j in $jars) {
    $name = Split-Path -Leaf $j
    if (-not (Test-Path (Join-Path $lib $name))) {
        docker cp "logetl-namenode:$j" (Join-Path $lib $name)
        if ($LASTEXITCODE -ne 0) { throw "docker cp failed for $j (is 'docker compose up -d' running?)" }
    }
}
$cp = (Get-ChildItem $lib -Filter *.jar | ForEach-Object { $_.FullName }) -join ";"
$sources = Get-ChildItem (Join-Path $here "src") -Recurse -Filter *.java | ForEach-Object { $_.FullName }
javac --release 8 -nowarn -cp $cp -d $classes @sources
if ($LASTEXITCODE -ne 0) { throw "javac failed" }
# the 'jar' tool is often not on PATH on Windows (Oracle's javapath shim only exposes java/javac)
$jarTool = (Get-Command jar -ErrorAction SilentlyContinue).Source
if (-not $jarTool) {
    $javaHome = ((cmd /c "java -XshowSettings:properties -version 2>&1" | Select-String "java.home") -split "=")[1].Trim()
    $jarTool = Join-Path $javaHome "bin\jar.exe"
}
& $jarTool --create --file (Join-Path $build "logetl-mr.jar") --main-class logetl.mr.Driver -C $classes .
if ($LASTEXITCODE -ne 0) { throw "jar failed" }
Write-Host "built $(Join-Path $build 'logetl-mr.jar')"
