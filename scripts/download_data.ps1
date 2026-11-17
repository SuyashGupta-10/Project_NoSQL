# Downloads the two official NASA HTTP traces and decompresses them into data/.
# Decompression is the only processing the project statement allows outside the pipelines.
$ErrorActionPreference = "Stop"
$data = Join-Path (Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)) "data"
New-Item -ItemType Directory -Force $data | Out-Null
foreach ($m in "Jul95", "Aug95") {
    $gz = Join-Path $data "NASA_access_log_$m.gz"
    $out = Join-Path $data "NASA_access_log_$m"
    if (-not (Test-Path $gz)) {
        Invoke-WebRequest "https://ita.ee.lbl.gov/traces/NASA_access_log_$m.gz" -OutFile $gz -UseBasicParsing
    }
    if (-not (Test-Path $out)) {
        $in = [IO.File]::OpenRead($gz)
        $gzip = New-Object IO.Compression.GZipStream($in, [IO.Compression.CompressionMode]::Decompress)
        $dst = [IO.File]::Create($out)
        $gzip.CopyTo($dst); $dst.Close(); $gzip.Close(); $in.Close()
    }
    Write-Host "ready: $out"
}
