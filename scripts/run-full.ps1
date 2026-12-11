param(
    [ValidateSet('Pilot', 'S', 'Full')]
    [string]$Mode = 'Full',
    [ValidateRange(1, 10)][int]$Repeats = 3,
    [ValidateRange(1, 16)][int]$ExecutorGiB = 3,
    [ValidateRange(1, 16)][int]$DriverGiB = 2,
    [ValidateRange(1, 16)][int]$HeavyExecutorGiB = 6,
    [ValidateRange(1, 16)][int]$HeavyDriverGiB = 3,
    [string[]]$RetryProfile = @(),
    [ValidateRange(2, 4)][int]$MaxExecutors = 4,
    [ValidateRange(8, 1024)][int]$Partitions = 64,
    [ValidateRange(1, 8)][int]$DownloadWorkers = 3,
    [ValidateRange(1, 72)][double]$TimeoutHours = 6,
    [string]$RunId = ('r' + [DateTime]::UtcNow.ToString('yyMMddHHmmss')),
    [switch]$Resume,
    [switch]$RefreshRelease,
    [switch]$FrozenRelease,
    [switch]$UseLoadedImage
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$runtime = Join-Path $projectRoot 'data/runtime'
$dependencies = Join-Path $runtime 'python-packages'
$oldPythonPath = $env:PYTHONPATH
Push-Location -LiteralPath $projectRoot
try {
    foreach ($program in @('docker', 'kubectl', 'python')) {
        Get-Command $program -ErrorAction Stop | Out-Null
    }
    if ($RunId -cnotmatch '^r[a-z0-9]{2,17}$') { throw 'RunId must start with r and contain 3-18 lowercase letters/digits' }
    if ($RefreshRelease -and $FrozenRelease) { throw 'Choose one release policy' }
    $existingRun = Test-Path -LiteralPath "data/suite/$RunId" -PathType Container
    if ($existingRun -and -not $Resume) { throw "Run output already exists: $RunId. Choose a fresh run ID or use -Resume." }
    if ($Resume -and -not $existingRun) { throw '-Resume requires an existing run directory' }
    & python -B -c 'import sys; sys.exit(0 if sys.version_info >= (3, 10) else 1)'
    if ($LASTEXITCODE -ne 0) { throw 'Python 3.10 or newer is required' }
    & "$PSScriptRoot/setup-cluster.ps1" -UseLoadedImage:$UseLoadedImage
    $env:PYTHONPATH = $dependencies
    if (-not (Test-Path -LiteralPath (Join-Path $dependencies 'yaml/__init__.py'))) {
        & python -m pip install --disable-pip-version-check --no-cache-dir --target $dependencies 'PyYAML==6.0.3'
        if ($LASTEXITCODE -ne 0) { throw 'Could not install suite dependencies' }
    }
    $suiteArgs = @(
        '--mode', $Mode.ToLowerInvariant(), '--run', $RunId,
        '--kubeconfig', (Join-Path $runtime 'openalex-lake.kubeconfig'),
        '--credentials', (Join-Path $runtime 'lake-s3.env'),
        '--repeats', $Repeats, '--executor-gib', $ExecutorGiB, '--driver-gib', $DriverGiB,
        '--heavy-executor-gib', $HeavyExecutorGiB, '--heavy-driver-gib', $HeavyDriverGiB, '--partitions', $Partitions,
        '--max-executors', $MaxExecutors,
        '--download-workers', $DownloadWorkers, '--timeout-hours', $TimeoutHours.ToString([Globalization.CultureInfo]::InvariantCulture)
    )
    if ($RefreshRelease) { $suiteArgs += '--refresh-release' }
    if ($FrozenRelease) { $suiteArgs += '--frozen-release' }
    if ($Resume) { $suiteArgs += '--resume' }
    foreach ($retry in $RetryProfile) { $suiteArgs += @('--retry-profile', $retry) }
    & python -B -m openalex_lake.suite @suiteArgs
    if ($LASTEXITCODE -ne 0) { throw "Suite $RunId stopped. Inspect data/suite/$RunId for logs." }
} finally {
    $env:PYTHONPATH = $oldPythonPath
    Pop-Location
}
