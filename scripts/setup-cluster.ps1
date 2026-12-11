# Create (or reuse) the isolated kind cluster and deploy SeaweedFS, Iceberg REST, Trino and Superset.
# Generates the in-cluster credentials under data/runtime/ and builds the Spark and Superset images.
# -UseLoadedImage skips Docker/kind checks and image builds when the cluster already has both images.
param(
    [switch]$UseLoadedImage
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $projectRoot
$runtime = Join-Path $projectRoot 'data/runtime'
$kind = Join-Path $runtime 'kind-v0.31.0.exe'
$onWindows = [Environment]::OSVersion.Platform -eq [PlatformID]::Win32NT
$config = Join-Path $runtime 'openalex-lake.kubeconfig'
$secretFile = Join-Path $runtime 'lake-s3.env'
$dependencies = Join-Path $runtime 'python-packages'
$cache = Join-Path $runtime 'kube-cache'
$image = 'openalex-spark:3.5.9-iceberg1.10.1'
$supersetImage = 'openalex-superset:4.1.2'
$supersetFile = Join-Path $runtime 'superset.env'
New-Item -ItemType Directory -Path $runtime -Force | Out-Null

function Invoke-Checked([string]$Program) {
    & $Program @args
    if ($LASTEXITCODE -ne 0) {
        throw "$Program returned exit code $LASTEXITCODE"
    }
}

function Invoke-Kube {
    Invoke-Checked kubectl --kubeconfig $config --cache-dir $cache -n openalex-lake @args
}

if (-not $UseLoadedImage) {
    Invoke-Checked docker version --format '{{.Server.Version}}'
    if (-not $onWindows) {
        $kind = (Get-Command kind -CommandType Application -ErrorAction Stop).Source
        if ((Invoke-Checked $kind version) -notmatch 'kind v0\.31\.0') {
            throw 'Install kind v0.31.0 for the target OS before starting the suite'
        }
    } elseif (-not (Test-Path -LiteralPath $kind -PathType Leaf)) {
        Invoke-WebRequest -UseBasicParsing -Uri 'https://github.com/kubernetes-sigs/kind/releases/download/v0.31.0/kind-windows-amd64' -OutFile "$kind.partial"
        $expected = '2c3a9ff954de16244380778683cf99e271bfc2fac9c6c4e797e4623c45e59d9d'
        if ((Get-FileHash -Algorithm SHA256 -LiteralPath "$kind.partial").Hash -ne $expected) {
            throw 'kind v0.31.0 checksum verification failed'
        }
        Move-Item -LiteralPath "$kind.partial" -Destination $kind
    }
    $clusters = @(Invoke-Checked $kind get clusters)
    if ($clusters -notcontains 'openalex-lake') {
        Invoke-Checked $kind create cluster --name openalex-lake --config infra/kubernetes/kind.yaml --kubeconfig $config --wait 120s --retain
    }
}
if ((Invoke-Checked kubectl --kubeconfig $config --cache-dir $cache config current-context) -ne 'kind-openalex-lake') {
    throw 'Expected the isolated Project 4 cluster context'
}
Invoke-Checked kubectl --kubeconfig $config --cache-dir $cache get nodes -o wide
Invoke-Checked kubectl --kubeconfig $config --cache-dir $cache -n kube-system rollout status deployment/coredns --timeout=180s
Invoke-Checked kubectl --kubeconfig $config --cache-dir $cache apply -f infra/kubernetes/namespace.yaml

if (-not (Test-Path -LiteralPath $secretFile)) {
    $previous = Invoke-Kube get secret lake-s3 --ignore-not-found -o name
    if ($previous) {
        throw 'The cluster already contains lake-s3. Use the credential file from its original setup.'
    }
    $access = 'openalex' + [System.Guid]::NewGuid().ToString('N')
    $secret = [System.Guid]::NewGuid().ToString('N') + [System.Guid]::NewGuid().ToString('N')
    $credentialLines = "AWS_ACCESS_KEY_ID=$access`nAWS_SECRET_ACCESS_KEY=$secret`n"
    [IO.File]::WriteAllText($secretFile, $credentialLines, [Text.UTF8Encoding]::new($false))
}
if (-not (Invoke-Kube get secret lake-s3 --ignore-not-found -o name)) {
    Invoke-Kube create secret generic lake-s3 --from-env-file $secretFile
}
if (-not (Test-Path -LiteralPath $supersetFile)) {
    if (Invoke-Kube get secret superset-admin --ignore-not-found -o name) {
        throw 'The cluster already contains superset-admin. Use the credential file from its original setup.'
    }
    $supersetKey = [System.Guid]::NewGuid().ToString('N') + [System.Guid]::NewGuid().ToString('N')
    $adminPassword = [System.Guid]::NewGuid().ToString('N').Substring(0, 20)
    $supersetLines = "SUPERSET_SECRET_KEY=$supersetKey`nADMIN_PASSWORD=$adminPassword`n"
    [IO.File]::WriteAllText($supersetFile, $supersetLines, [Text.UTF8Encoding]::new($false))
}
if (-not (Invoke-Kube get secret superset-admin --ignore-not-found -o name)) {
    Invoke-Kube create secret generic superset-admin --from-env-file $supersetFile
}

Invoke-Kube apply -f infra/kubernetes/stack.yaml
if (-not $UseLoadedImage) {
    Invoke-Checked python -B scripts/fetch_spark_jars.py
    foreach ($build in @(
        @{ Name = $image; Args = @('--file', 'infra/spark.Dockerfile', '--tag', $image, '--build-context', "lake-jars=$runtime/spark-jars", '.') },
        @{ Name = $supersetImage; Args = @('--file', 'infra/superset.Dockerfile', '--tag', $supersetImage, 'infra') }
    )) {
        for ($attempt = 1; $attempt -le 3; $attempt++) {
            & docker build @($build.Args)
            if ($LASTEXITCODE -eq 0) { break }
            if ($attempt -eq 3) { throw "$($build.Name) image build failed after three attempts" }
            Write-Output "Retrying $($build.Name) image build after attempt $attempt"
            Start-Sleep -Seconds 5
        }
        Invoke-Checked $kind load docker-image $build.Name --name openalex-lake
    }
}
# Superset starts only after its image is inside kind, so the pod never waits on a registry pull.
Invoke-Kube apply -f infra/kubernetes/superset.yaml

# boto3 for the suite runner, installed next to the other runtime packages.
if (-not (Test-Path -LiteralPath (Join-Path $dependencies 'boto3/__init__.py'))) {
    Invoke-Checked python -m pip install --disable-pip-version-check --no-cache-dir --target $dependencies boto3==1.42.15
}
foreach ($service in @('object-store', 'iceberg-rest', 'trino', 'superset')) {
    Invoke-Kube rollout status "deployment/$service" --timeout=600s
}
