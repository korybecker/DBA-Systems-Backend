# backend/scripts/phase5f_rehearsal.ps1
#
# Isolated production-copy rehearsal environment helper (Phase 5F.1B.7 safety
# correction). Provisions/verifies a separate PostgreSQL container, volume and
# internal network on a dedicated loopback port for a restored production
# database copy, restores a local dump with mandatory integrity checks, and
# compares aggregate source/restore material-table counts.
#
# Safety properties:
# - Never touches dba_postgres_test, port 5432, .env, .env.test, or unrelated
#   configuration files. Env-file paths are restricted to backend\.env.rehearsal[.suffix].
# - Never prints passwords, connection strings, customer rows, or raw
#   PostgreSQL/Docker error output. Failures produce safe stage summaries.
# - Validates local Docker context, container identity labels, internal-only
#   network, dedicated volume, loopback-only proxy port, and target database.
# - Requires verified SHA-256 and expected source migration head before restore;
#   requires explicit external restricted output paths and encrypted-storage
#   attestation for prod_rehearsal_test.
# - Failed restores always overwrite the restore report with status=failed so
#   they cannot be mistaken for successful verified restores.
#
# ASCII-only on purpose: Windows PowerShell 5.1 reads BOM-less scripts using
# the system ANSI code page.

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('setup', 'start', 'stop', 'status', 'verify', 'restore', 'teardown', 'storage-check')]
    [string]$Action,

    [string]$Image = 'postgres:18',

    [ValidateRange(1024, 65535)]
    [int]$Port = 55432,

    [string]$Database = 'prod_rehearsal_test',

    [string]$EnvFile = '',

    [string]$DumpPath = '',

    [string]$ExpectedSha256 = '',

    [int]$ExpectedMigrationHead = 0,

    [string]$SourceAggregatesBeforePath = '',

    [string]$SourceAggregatesAfterPath = '',

    [string]$OutputDir = '',

    [switch]$ConfirmEncryptedStorage,

    [switch]$ConfirmUnencryptedStorageException,

    [switch]$PurgeVolume
)

$ErrorActionPreference = 'Stop'

if ($ConfirmEncryptedStorage -and $ConfirmUnencryptedStorageException) {
    throw 'Storage attestation options are mutually exclusive: choose either -ConfirmEncryptedStorage or -ConfirmUnencryptedStorageException, not both.'
}

$StorageAttestationStatus = 'not_attested_non_production_copy'
if ($ConfirmEncryptedStorage) {
    $StorageAttestationStatus = 'encrypted_confirmed'
} elseif ($ConfirmUnencryptedStorageException) {
    $StorageAttestationStatus = 'temporary_unencrypted_exception_approved'
}

$ContainerName = 'dba_prod_rehearsal_test'
$ProxyName = 'dba_prod_rehearsal_test_proxy'
$VolumeName = 'dba_prod_rehearsal_test_pgdata'
$NetworkName = 'dba_prod_rehearsal_test_net'
$EdgeNetworkName = 'dba_prod_rehearsal_test_edge_net'
$DbUser = 'rehearsal_admin'
$ProxyScript = Join-Path $PSScriptRoot 'phase5f_rehearsal_proxy.pl'
$BackendDir = [System.IO.Path]::GetFullPath((Split-Path -Parent $PSScriptRoot))
$WorkspaceDir = [System.IO.Path]::GetFullPath((Split-Path -Parent $BackendDir))
$PreservationScript = Join-Path $PSScriptRoot 'phase5f_rehearsal_preservation.py'
$ProductionCopyDatabase = 'prod_rehearsal_test'

if ($Port -eq 5432) {
    throw 'Port 5432 is reserved for the existing dba_postgres_test container; choose a separate loopback port such as 55432.'
}
if ($Database -notmatch '^[a-z0-9_]+_rehearsal_test$') {
    throw 'Rehearsal database names must use lowercase letters, digits, underscores, and end with _rehearsal_test.'
}

if (-not $EnvFile) {
    $EnvFile = Join-Path $BackendDir '.env.rehearsal'
}
$EnvFile = [System.IO.Path]::GetFullPath($EnvFile)
$envLeaf = Split-Path -Leaf $EnvFile
$envParent = [System.IO.Path]::GetFullPath((Split-Path -Parent $EnvFile))
if ($envLeaf -notmatch '^\.env\.rehearsal(\.[A-Za-z0-9_-]+)?$') {
    throw 'Rehearsal env file must be named .env.rehearsal (or .env.rehearsal.<suffix>); refusing .env, .env.test, and unrelated configuration files.'
}
if ($envParent -ine $BackendDir) {
    throw 'Rehearsal env file must be located directly in the backend directory; refusing arbitrary paths.'
}

function Invoke-Docker {
    param(
        [Parameter(Mandatory = $true)][string[]]$DockerArgs,
        [switch]$AllowFailure
    )
    $previousEap = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $lines = @(& docker @DockerArgs 2>&1 | ForEach-Object { "$_" })
        $code = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $previousEap
    }
    if ($code -ne 0 -and -not $AllowFailure) {
        # Never propagate raw Docker output (may include host paths or context data).
        throw "docker $($DockerArgs[0]) failed (exit $code); raw output suppressed."
    }
    return [pscustomobject]@{ ExitCode = $code; Lines = $lines; Text = ($lines -join "`n") }
}

function Assert-LocalDockerContext {
    if ($env:DOCKER_HOST) {
        $dockerHost = $env:DOCKER_HOST.Trim().ToLowerInvariant()
        if (-not ($dockerHost.StartsWith('npipe://') -or $dockerHost -eq 'unix:///var/run/docker.sock')) {
            throw 'DOCKER_HOST points to a non-local/unknown Docker endpoint; refusing operation.'
        }
    }
    $contextResult = Invoke-Docker -DockerArgs @('context', 'show') -AllowFailure
    if ($contextResult.ExitCode -ne 0) {
        throw 'Docker CLI/context is unavailable; cannot verify local rehearsal runtime.'
    }
    $endpointResult = Invoke-Docker -DockerArgs @('context', 'inspect', '--format', '{{.Endpoints.docker.Host}}') -AllowFailure
    if ($endpointResult.ExitCode -ne 0) {
        throw 'Docker context endpoint could not be inspected safely.'
    }
    $endpoint = $endpointResult.Text.Trim().ToLowerInvariant()
    if (-not ($endpoint.StartsWith('npipe://') -or $endpoint -eq 'unix:///var/run/docker.sock')) {
        throw 'Docker context is not a local Docker Desktop/Linux socket; refusing remote or unknown Docker host.'
    }
}

function Get-DockerFirstObject {
    param([Parameter(Mandatory = $true)][string[]]$DockerArgs)
    $result = Invoke-Docker -DockerArgs $DockerArgs
    try {
        $parsed = $result.Text | ConvertFrom-Json
        $items = @($parsed)
        if ($items.Count -lt 1) { throw 'empty' }
        return $items[0]
    } catch {
        throw "Docker inspect payload could not be parsed for $($DockerArgs[0])."
    }
}

function Test-ContainerExists {
    $result = Invoke-Docker -DockerArgs @('container', 'inspect', $ContainerName) -AllowFailure
    return ($result.ExitCode -eq 0)
}

function Test-ProxyExists {
    $result = Invoke-Docker -DockerArgs @('container', 'inspect', $ProxyName) -AllowFailure
    return ($result.ExitCode -eq 0)
}

function Test-NetworkExists {
    param([string]$Network = $NetworkName)
    $result = Invoke-Docker -DockerArgs @('network', 'inspect', $Network) -AllowFailure
    return ($result.ExitCode -eq 0)
}

function Test-VolumeExists {
    $result = Invoke-Docker -DockerArgs @('volume', 'inspect', $VolumeName) -AllowFailure
    return ($result.ExitCode -eq 0)
}

function Test-LoopbackPort {
    param([Parameter(Mandatory = $true)][int]$TcpPort)
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $async = $client.BeginConnect('127.0.0.1', $TcpPort, $null, $null)
        if ($async.AsyncWaitHandle.WaitOne(500)) {
            $client.EndConnect($async)
            return $true
        }
        return $false
    } catch {
        return $false
    } finally {
        $client.Close()
    }
}

function Assert-ContainerExists {
    if (-not (Test-ContainerExists)) {
        throw "Rehearsal container $ContainerName does not exist. Run -Action setup first."
    }
}

function Assert-ContainerRunning {
    Assert-ContainerExists
    $state = Invoke-Docker -DockerArgs @('inspect', '-f', '{{.State.Running}}', $ContainerName)
    if ($state.Text.Trim() -ne 'true') {
        throw "Rehearsal container $ContainerName is not running. Run -Action start first."
    }
}

function Assert-SafeOutputDirectory {
    param(
        [Parameter(Mandatory = $true)][string]$Path,
        [bool]$ProductionCopy = $false
    )
    $full = [System.IO.Path]::GetFullPath($Path)
    if (Test-Path -LiteralPath $full -PathType Leaf) {
        throw 'Output path exists and is a file, not a directory.'
    }
    $prefix = $BackendDir.TrimEnd('\') + '\'
    if ($full.ToLowerInvariant() -ieq $BackendDir.ToLowerInvariant() -or $full.ToLowerInvariant().StartsWith($prefix.ToLowerInvariant())) {
        throw 'Refusing output inside the backend repository; choose an explicit external restricted path.'
    }
    if ($ProductionCopy) {
        $workspacePrefix = $WorkspaceDir.TrimEnd('\') + '\'
        if ($full.ToLowerInvariant() -ieq $WorkspaceDir.ToLowerInvariant() -or $full.ToLowerInvariant().StartsWith($workspacePrefix.ToLowerInvariant())) {
            throw 'Production-copy outputs must be outside the workspace entirely.'
        }
    }
    foreach ($cloudMarker in @('onedrive', 'dropbox', 'google drive', 'googledrive', 'iclouddrive')) {
        foreach ($segment in ($full -split '[\\/]')) {
            if ($segment.ToLowerInvariant().Contains($cloudMarker)) {
                throw 'Refusing output inside a cloud-synchronized folder; choose an explicit external local encrypted path.'
            }
        }
    }
    foreach ($envRoot in @($env:OneDrive, $env:OneDriveConsumer, $env:OneDriveCommercial)) {
        if ($envRoot) {
            $rootFull = [System.IO.Path]::GetFullPath($envRoot).TrimEnd('\') + '\'
            if ($full.ToLowerInvariant().StartsWith($rootFull.ToLowerInvariant())) {
                throw 'Refusing output inside a cloud-synchronized folder; choose an explicit external local encrypted path.'
            }
        }
    }
    $dirInfo = New-Object System.IO.DirectoryInfo($full)
    $probe = $dirInfo
    while ($probe) {
        $gitMarker = Join-Path $probe.FullName '.git'
        if (Test-Path -LiteralPath $gitMarker) {
            throw 'Refusing output inside a Git repository; choose an explicit external path.'
        }
        $probe = $probe.Parent
    }
    if (-not (Test-Path -LiteralPath $full)) {
        try {
            New-Item -ItemType Directory -Path $full -Force | Out-Null
        } catch {
            throw 'Could not create output directory.'
        }
    }
    $previousEap = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $userGrant = "$($env:USERNAME):(OI)(CI)F"
        & icacls $full /inheritance:r /grant:r $userGrant 'SYSTEM:(OI)(CI)F' 2>&1 | Out-Null
        $aclCode = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $previousEap
    }
    if ($aclCode -ne 0) {
        throw 'Failed to restrict NTFS permissions on output directory.'
    }
    return $full
}

function New-LocalPassword {
    $bytes = New-Object byte[] 24
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try {
        $rng.GetBytes($bytes)
    } finally {
        $rng.Dispose()
    }
    return (($bytes | ForEach-Object { $_.ToString('x2') }) -join '')
}

function Get-RehearsalDbPassword {
    if (-not (Test-Path -LiteralPath $EnvFile)) {
        throw "Rehearsal env file not found: $EnvFile. Run -Action setup first."
    }
    $urlLine = Get-Content -LiteralPath $EnvFile | Where-Object { $_ -match '^DATABASE_URL=' } | Select-Object -First 1
    if (-not $urlLine) {
        throw "Rehearsal env file has no DATABASE_URL: $EnvFile"
    }
    if ($urlLine -match '^DATABASE_URL=postgresql://[^:]+:([^@]+)@') {
        return $Matches[1]
    }
    throw "Rehearsal env file has an unsupported DATABASE_URL shape: $EnvFile"
}

function Invoke-RehearsalPsql {
    param(
        [Parameter(Mandatory = $true)][string]$Sql,
        [string]$TargetDatabase = $Database
    )
    $password = Get-RehearsalDbPassword
    $previous = $env:PGPASSWORD
    $previousEap = $ErrorActionPreference
    try {
        $env:PGPASSWORD = $password
        $ErrorActionPreference = 'Continue'
        $lines = @(& docker exec -e PGPASSWORD $ContainerName psql -h 127.0.0.1 -p 5432 -U $DbUser -d $TargetDatabase -v ON_ERROR_STOP=1 -At -F '|' -c $Sql 2>&1 | ForEach-Object { "$_" })
        $code = $LASTEXITCODE
        if ($code -ne 0) {
            throw "psql verification query failed (exit $code); raw database output suppressed."
        }
        return $lines
    } finally {
        $ErrorActionPreference = $previousEap
        if ($null -eq $previous) {
            Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
        } else {
            $env:PGPASSWORD = $previous
        }
    }
}

function Write-RehearsalEnvFile {
    param(
        [Parameter(Mandatory = $true)][string]$Path,
        [Parameter(Mandatory = $true)][string]$Password,
        [Parameter(Mandatory = $true)][int]$RehearsalPort,
        [Parameter(Mandatory = $true)][string]$RehearsalDatabase
    )
    $lines = @(
        '# Local isolated Phase 5F production-copy rehearsal environment. Ignored by git.',
        '# Local container credentials only; never reuse production credentials here.',
        'APP_ENV=test',
        "DATABASE_URL=postgresql://${DbUser}:${Password}@127.0.0.1:${RehearsalPort}/${RehearsalDatabase}",
        'DB_SSL=disable'
    )
    Set-Content -LiteralPath $Path -Value $lines -Encoding ASCII
    $previousEap = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        & icacls $Path /inheritance:r /grant:r "$($env:USERNAME):(F)" 'SYSTEM:(F)' 2>&1 | Out-Null
        $aclCode = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $previousEap
    }
    if ($aclCode -ne 0) {
        throw "Failed to restrict NTFS permissions on $Path."
    }
}

function Get-RehearsalVerification {
    param([string]$TargetDatabase = $Database)
    $serverVersion = @(Invoke-RehearsalPsql -TargetDatabase $TargetDatabase -Sql 'SHOW server_version;')[0]
    $hasMigrations = @(Invoke-RehearsalPsql -TargetDatabase $TargetDatabase -Sql "SELECT CASE WHEN to_regclass('public._migrations') IS NULL THEN 0 ELSE 1 END;")[0].Trim()
    if ($hasMigrations -eq '1') {
        $migrationLine = @(Invoke-RehearsalPsql -TargetDatabase $TargetDatabase -Sql "SELECT COALESCE(MAX(version),0) || '|' || count(*) FROM _migrations;")[0]
        $migrationParts = $migrationLine -split '\|'
    } else {
        $migrationParts = @('-1', '0')
    }
    $objectLine = @(Invoke-RehearsalPsql -TargetDatabase $TargetDatabase -Sql "SELECT (SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relkind IN ('r','p')) || '|' || (SELECT count(*) FROM pg_indexes WHERE schemaname = 'public') || '|' || (SELECT count(*) FROM pg_constraint co JOIN pg_class c ON c.oid = co.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public') || '|' || (SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relkind = 'S') || '|' || (SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND NOT t.tgisinternal) || '|' || (SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'public');")[0]
    $objectParts = $objectLine -split '\|'
    $extensionLine = @(Invoke-RehearsalPsql -TargetDatabase $TargetDatabase -Sql "SELECT COALESCE(string_agg(extname, ',' ORDER BY extname), '') FROM pg_extension;")[0]
    $extensions = @()
    if ($extensionLine) {
        $extensions = @($extensionLine -split ',' | Where-Object { $_ })
    }
    return [ordered]@{
        captured_at = (Get-Date).ToUniversalTime().ToString('o')
        status = 'passed'
        container = $ContainerName
        database = $TargetDatabase
        server_version = $serverVersion
        migration_head = [int]$migrationParts[0]
        migrations_count = [int]$migrationParts[1]
        schema_objects = [ordered]@{
            tables = [int]$objectParts[0]
            indexes = [int]$objectParts[1]
            constraints = [int]$objectParts[2]
            sequences = [int]$objectParts[3]
            triggers = [int]$objectParts[4]
            functions = [int]$objectParts[5]
        }
        extensions = $extensions
        checksum = [ordered]@{
            sha256 = ''
            verified = $false
        }
    }
}

function Write-JsonFile {
    param(
        [Parameter(Mandatory = $true)][string]$Path,
        [Parameter(Mandatory = $true)]$Object
    )
    $parent = Split-Path -Parent $Path
    if ($parent -and -not (Test-Path -LiteralPath $parent)) {
        New-Item -ItemType Directory -Path $parent -Force | Out-Null
    }
    $json = $Object | ConvertTo-Json -Depth 10
    $tempPath = "$Path.tmp.$([Guid]::NewGuid().ToString('N'))"
    [System.IO.File]::WriteAllText($tempPath, $json, (New-Object System.Text.UTF8Encoding($false)))
    Move-Item -LiteralPath $tempPath -Destination $Path -Force
}

function Assert-RehearsalEnvironment {
    param([string]$TargetDatabase = $Database)
    Assert-LocalDockerContext
    if (-not (Test-ContainerExists) -or -not (Test-ProxyExists)) {
        throw "Rehearsal containers are missing. Run -Action setup first."
    }
    $dbInfo = Get-DockerFirstObject -DockerArgs @('inspect', $ContainerName)
    if (-not $dbInfo.State.Running) { throw 'Rehearsal database container is not running.' }
    $dbLabels = @{}
    if ($dbInfo.Config.Labels) {
        foreach ($prop in $dbInfo.Config.Labels.PSObject.Properties) { $dbLabels[$prop.Name] = $prop.Value }
    }
    if ($dbLabels['phase5f.rehearsal'] -ne 'true' -or $dbLabels['phase5f.rehearsal.role'] -ne 'database') {
        throw 'Rehearsal database container identity labels do not match.'
    }
    $dbNetworks = @($dbInfo.NetworkSettings.Networks.PSObject.Properties.Name)
    if ($dbNetworks.Count -ne 1 -or $dbNetworks[0] -ne $NetworkName) {
        throw 'Rehearsal database container must be attached only to the internal rehearsal network.'
    }
    $volumeOk = $false
    foreach ($mount in @($dbInfo.Mounts)) {
        if ($mount.Type -eq 'volume' -and $mount.Name -eq $VolumeName -and $mount.Destination -eq '/var/lib/postgresql') {
            $volumeOk = $true
        }
    }
    if (-not $volumeOk) {
        throw 'Rehearsal database container is not using the expected dedicated volume.'
    }
    $networkInfo = Get-DockerFirstObject -DockerArgs @('network', 'inspect', $NetworkName)
    if ($networkInfo.Internal -ne $true) {
        throw 'Rehearsal database network must be internal-only.'
    }
    $proxyInfo = Get-DockerFirstObject -DockerArgs @('inspect', $ProxyName)
    if (-not $proxyInfo.State.Running) { throw 'Rehearsal loopback proxy is not running.' }
    $proxyLabels = @{}
    if ($proxyInfo.Config.Labels) {
        foreach ($prop in $proxyInfo.Config.Labels.PSObject.Properties) { $proxyLabels[$prop.Name] = $prop.Value }
    }
    if ($proxyLabels['phase5f.rehearsal'] -ne 'true' -or $proxyLabels['phase5f.rehearsal.role'] -ne 'proxy') {
        throw 'Rehearsal proxy container identity labels do not match.'
    }
    if ($proxyLabels['phase5f.rehearsal.port'] -ne "$Port") {
        throw 'Rehearsal proxy port label does not match the target port.'
    }
    $proxyNetworks = @($proxyInfo.NetworkSettings.Networks.PSObject.Properties.Name)
    if (-not ($proxyNetworks -contains $NetworkName -and $proxyNetworks -contains $EdgeNetworkName)) {
        throw 'Rehearsal proxy must be attached to the edge and internal rehearsal networks.'
    }
    $bindingProp = $proxyInfo.HostConfig.PortBindings.PSObject.Properties['5432/tcp']
    $bindings = @()
    if ($bindingProp) { $bindings = @($bindingProp.Value) }
    if ($bindings.Count -lt 1) { throw 'Rehearsal proxy has no loopback port binding.' }
    foreach ($binding in $bindings) {
        if ($binding.HostIp -ne '127.0.0.1' -or "$($binding.HostPort)" -ne "$Port") {
            throw 'Rehearsal proxy must publish only 127.0.0.1 on the expected port.'
        }
    }
    $dbExists = @(Invoke-RehearsalPsql -TargetDatabase 'postgres' -Sql "SELECT count(*) FROM pg_database WHERE datname = '$TargetDatabase';")[0].Trim()
    if ($dbExists -ne '1') {
        throw "Target rehearsal database $TargetDatabase does not exist in $ContainerName."
    }
}

function Invoke-Setup {
    Assert-LocalDockerContext
    if (-not (Test-Path -LiteralPath $ProxyScript)) {
        throw "Rehearsal proxy script not found: $ProxyScript"
    }
    if ((Test-ContainerExists) -or (Test-ProxyExists)) {
        throw 'Rehearsal containers already exist. Inspect with -Action status or remove with -Action teardown -PurgeVolume.'
    }
    if (Test-VolumeExists) {
        throw "Rehearsal volume $VolumeName already exists. Run -Action teardown -PurgeVolume first for a clean rehearsal environment."
    }
    if (-not (Test-NetworkExists -Network $NetworkName)) {
        Invoke-Docker -DockerArgs @('network', 'create', '--driver', 'bridge', '--internal', $NetworkName) | Out-Null
    }
    if (-not (Test-NetworkExists -Network $EdgeNetworkName)) {
        Invoke-Docker -DockerArgs @('network', 'create', '--driver', 'bridge', $EdgeNetworkName) | Out-Null
    }
    Invoke-Docker -DockerArgs @('volume', 'create', $VolumeName) | Out-Null

    $password = New-LocalPassword
    $previousPgPassword = $env:POSTGRES_PASSWORD
    try {
        $env:POSTGRES_PASSWORD = $password
        $dockerArgs = @(
            'run', '-d',
            '--name', $ContainerName,
            '--restart', 'no',
            '--network', $NetworkName,
            '--label', 'phase5f.rehearsal=true',
            '--label', 'phase5f.rehearsal.role=database',
            '--label', "phase5f.rehearsal.database=$Database",
            '-e', "POSTGRES_USER=$DbUser",
            '--env', 'POSTGRES_PASSWORD',
            '-e', "POSTGRES_DB=$Database",
            '-v', "${VolumeName}:/var/lib/postgresql",
            $Image
        )
        Invoke-Docker -DockerArgs $dockerArgs | Out-Null
    } finally {
        if ($null -eq $previousPgPassword) {
            Remove-Item Env:POSTGRES_PASSWORD -ErrorAction SilentlyContinue
        } else {
            $env:POSTGRES_PASSWORD = $previousPgPassword
        }
    }

    $ready = $false
    for ($attempt = 0; $attempt -lt 60; $attempt++) {
        $probe = Invoke-Docker -DockerArgs @('exec', $ContainerName, 'pg_isready', '-U', $DbUser, '-d', $Database) -AllowFailure
        if ($probe.ExitCode -eq 0) {
            $ready = $true
            break
        }
        Start-Sleep -Seconds 1
    }
    if (-not $ready) {
        throw "Rehearsal database did not become ready within 60 seconds. Container $ContainerName is left for inspection."
    }

    # The PostgreSQL container stays on an internal-only network with no
    # outbound route. A stateless loopback proxy (no credentials, no data)
    # exposes it only on 127.0.0.1:<Port> for host-side tooling.
    $proxyArgs = @(
        'run', '-d',
        '--name', $ProxyName,
        '--restart', 'no',
        '--network', $EdgeNetworkName,
        '--label', 'phase5f.rehearsal=true',
        '--label', 'phase5f.rehearsal.role=proxy',
        '--label', "phase5f.rehearsal.port=$Port",
        '-p', "127.0.0.1:${Port}:5432",
        '--entrypoint', 'perl',
        '-v', "${ProxyScript}:/phase5f_rehearsal_proxy.pl:ro",
        $Image,
        '/phase5f_rehearsal_proxy.pl'
    )
    Invoke-Docker -DockerArgs $proxyArgs | Out-Null
    Invoke-Docker -DockerArgs @('network', 'connect', $NetworkName, $ProxyName) | Out-Null

    $portReady = $false
    for ($attempt = 0; $attempt -lt 30; $attempt++) {
        if (Test-LoopbackPort -TcpPort $Port) {
            $portReady = $true
            break
        }
        Start-Sleep -Milliseconds 500
    }
    if (-not $portReady) {
        throw "Rehearsal loopback port $Port did not become reachable. Inspect containers $ContainerName and $ProxyName."
    }

    Write-RehearsalEnvFile -Path $EnvFile -Password $password -RehearsalPort $Port -RehearsalDatabase $Database
    Write-Output "Started isolated rehearsal database $ContainerName ($Image) on internal network $NetworkName."
    Write-Output "Started stateless loopback proxy $ProxyName on 127.0.0.1:$Port (database container has no outbound route)."
    Write-Output "Wrote isolated rehearsal env file: $EnvFile (gitignored, ACL-restricted, local credentials only)."
    Write-Output 'Rehearsal runtime has no provider credentials and no application/worker processes.'
    Write-Output 'Before restoring a production copy, use -Action storage-check. Acknowledge encrypted storage with -ConfirmEncryptedStorage, or the approved temporary unencrypted local-storage exception with -ConfirmUnencryptedStorageException; see docs/PHASE5F_BACKUP_AND_REHEARSAL.md.'
}

function Invoke-Status {
    if (-not (Test-ContainerExists)) {
        Write-Output "Container ${ContainerName}: not created."
    } else {
        $status = Invoke-Docker -DockerArgs @('inspect', '--format', '{{.State.Status}}|{{.Config.Image}}', $ContainerName)
        Write-Output "Container ${ContainerName}: $($status.Text.Trim())"
    }
    if (-not (Test-ProxyExists)) {
        Write-Output "Proxy ${ProxyName}: not created."
    } else {
        $proxyStatus = Invoke-Docker -DockerArgs @('inspect', '--format', '{{.State.Status}}|{{json .HostConfig.PortBindings}}', $ProxyName)
        Write-Output "Proxy ${ProxyName}: $($proxyStatus.Text.Trim())"
    }
    if (Test-NetworkExists -Network $NetworkName) {
        $internal = Invoke-Docker -DockerArgs @('network', 'inspect', '--format', '{{.Internal}}', $NetworkName)
        Write-Output "Database network ${NetworkName}: internal=$($internal.Text.Trim())"
    }
    Write-Output "Volume $VolumeName exists=$(Test-VolumeExists)"
    Write-Output "Rehearsal env file exists=$(Test-Path -LiteralPath $EnvFile)"
    Write-Output "Rehearsal target: 127.0.0.1:$Port/$Database"
}

function Invoke-StorageCheck {
    Write-Output 'Docker Desktop WSL backing storage candidates:'
    $found = $false
    $seen = @{}
    foreach ($root in @((Join-Path $env:LOCALAPPDATA 'Docker\wsl'), (Join-Path $env:LOCALAPPDATA 'Docker\DockerDesktopWSL'))) {
        if (Test-Path -LiteralPath $root) {
            Get-ChildItem -LiteralPath $root -Recurse -Filter '*.vhdx' -ErrorAction SilentlyContinue | ForEach-Object {
                $key = $_.FullName.ToLowerInvariant()
                if ($seen.ContainsKey($key)) { return }
                $seen[$key] = $true
                $found = $true
                $drive = [System.IO.Path]::GetPathRoot($_.FullName).TrimEnd('\')
                Write-Output "  $($_.FullName)  bytes=$($_.Length)  drive=$drive"
                Write-Output "    Verify elevated with: manage-bde -status $drive"
            }
        }
    }
    if (-not $found) {
        Write-Output '  No Docker WSL VHDX files found under the default user Docker directories; check Docker Desktop Settings > Resources > Advanced > Disk image location.'
    }
    $dockerRoot = Invoke-Docker -DockerArgs @('info', '--format', '{{.DockerRootDir}}') -AllowFailure
    if ($dockerRoot.ExitCode -eq 0) {
        Write-Output "Docker daemon storage root (inside VM): $($dockerRoot.Text.Trim())"
    }
    Write-Output 'Requirement: the Windows drive holding every Docker/WSL VHDX must show Protection Status: Protection On. If not, enable BitLocker/device encryption or move Docker Desktop Disk image location to an encrypted drive and re-verify before restoring production data.'
    Write-Output 'Also verify the explicit external output directory and any backup/audit artifact path are on that encrypted drive and outside Git/cloud-synced folders.'
}

function Invoke-Restore {
    if (-not $DumpPath) {
        throw 'Restore requires -DumpPath pointing at the verified production application dump.'
    }
    if (-not $OutputDir) {
        throw 'Restore requires an explicit external restricted -OutputDir.'
    }
    $productionCopy = ($Database -eq $ProductionCopyDatabase)
    $resolvedOutputDir = Assert-SafeOutputDirectory -Path $OutputDir -ProductionCopy $productionCopy
    $reportPath = Join-Path $resolvedOutputDir 'restore_report.json'
    $dumpFull = [System.IO.Path]::GetFullPath($DumpPath)
    $dumpExists = Test-Path -LiteralPath $dumpFull -PathType Leaf
    $dumpName = Split-Path -Leaf $dumpFull
    $dumpBytes = 0
    if ($dumpExists) { $dumpBytes = (Get-Item -LiteralPath $dumpFull).Length }
    $report = [ordered]@{
        captured_at = (Get-Date).ToUniversalTime().ToString('o')
        status = 'started'
        container = $ContainerName
        database = $Database
        production_copy = $productionCopy
        storage_encryption_confirmed_by_operator = [bool]$ConfirmEncryptedStorage
        unencrypted_storage_exception_acknowledged_by_operator = [bool]$ConfirmUnencryptedStorageException
        storage_encryption_status = $StorageAttestationStatus
        output_directory = $resolvedOutputDir
        dump_file = $dumpName
        dump_bytes = $dumpBytes
        expected_sha256 = $ExpectedSha256
        expected_migration_head = $ExpectedMigrationHead
        checksum = [ordered]@{ sha256 = ''; verified = $false }
        server_version = $null
        migration_head = $null
        migrations_count = $null
        schema_objects = $null
        extensions = @()
        migration_head_verified = $false
        preservation = $null
        error = $null
    }
    Write-JsonFile -Path $reportPath -Object $report
    $stage = 'preflight'
    try {
        if (-not $dumpExists) { throw 'dump_missing' }
        if ($ExpectedSha256 -notmatch '^[0-9a-fA-F]{64}$') {
            throw 'expected_sha256_required'
        }
        if ($ExpectedMigrationHead -lt 1) {
            throw 'expected_source_migration_head_required'
        }
        if ($productionCopy -and -not ($ConfirmEncryptedStorage -or $ConfirmUnencryptedStorageException)) {
            throw 'storage_attestation_required'
        }
        if ($productionCopy) {
            if (-not $SourceAggregatesBeforePath -or -not $SourceAggregatesAfterPath) {
                throw 'source_aggregate_captures_required'
            }
        }
        if (($SourceAggregatesBeforePath -and -not $SourceAggregatesAfterPath) -or (-not $SourceAggregatesBeforePath -and $SourceAggregatesAfterPath)) {
            throw 'both_source_aggregate_captures_required'
        }

        $stage = 'checksum_verification'
        $hash = (Get-FileHash -Algorithm SHA256 -LiteralPath $dumpFull).Hash.ToLowerInvariant()
        $normalizedExpected = $ExpectedSha256.Trim().ToLowerInvariant()
        if ($hash -ne $normalizedExpected) {
            throw 'sha256_mismatch'
        }
        $report.checksum.sha256 = $hash
        $report.checksum.verified = $true

        $stage = 'environment_verification'
        Assert-RehearsalEnvironment -TargetDatabase $Database

        $stage = 'target_empty_check'
        $existingObjects = @(Invoke-RehearsalPsql -TargetDatabase $Database -Sql "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relkind IN ('r','p','S','v','m','f');")[0]
        if ($existingObjects.Trim() -ne '0') {
            throw 'restore_target_not_empty'
        }
        Invoke-RehearsalPsql -TargetDatabase $Database -Sql 'DROP SCHEMA IF EXISTS public CASCADE;' | Out-Null

        $stage = 'pg_restore'
        $dumpDirectory = Split-Path -Parent $dumpFull
        $password = Get-RehearsalDbPassword
        $previous = $env:PGPASSWORD
        try {
            $env:PGPASSWORD = $password
            $restoreArgs = @(
                'run', '--rm',
                '--network', $NetworkName,
                '-v', "${dumpDirectory}:/backup:ro",
                '-e', 'PGPASSWORD',
                $Image,
                'pg_restore',
                '-h', $ContainerName,
                '-p', '5432',
                '-U', $DbUser,
                '-d', $Database,
                '--no-owner',
                '--no-privileges',
                '--single-transaction',
                '--exit-on-error',
                "/backup/$dumpName"
            )
            $restoreResult = Invoke-Docker -DockerArgs $restoreArgs -AllowFailure
            if ($restoreResult.ExitCode -ne 0) {
                throw "pg_restore_failed_exit_$($restoreResult.ExitCode)"
            }
        } finally {
            if ($null -eq $previous) {
                Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
            } else {
                $env:PGPASSWORD = $previous
            }
        }

        $stage = 'post_restore_verification'
        $verification = Get-RehearsalVerification -TargetDatabase $Database
        $report.server_version = $verification.server_version
        $report.migration_head = $verification.migration_head
        $report.migrations_count = $verification.migrations_count
        $report.schema_objects = $verification.schema_objects
        $report.extensions = $verification.extensions

        $stage = 'migration_head_check'
        if ([int]$verification.migration_head -ne $ExpectedMigrationHead) {
            throw 'restored_migration_head_mismatch'
        }
        $report.migration_head_verified = $true

        if ($SourceAggregatesBeforePath -and $SourceAggregatesAfterPath) {
            $stage = 'preservation_check'
            $beforeFull = [System.IO.Path]::GetFullPath($SourceAggregatesBeforePath)
            $afterFull = [System.IO.Path]::GetFullPath($SourceAggregatesAfterPath)
            if (-not (Test-Path -LiteralPath $beforeFull -PathType Leaf) -or -not (Test-Path -LiteralPath $afterFull -PathType Leaf)) {
                throw 'source_aggregate_capture_file_missing'
            }
            $pythonExe = Join-Path $BackendDir 'venv\Scripts\python.exe'
            if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) {
                throw 'rehearsal_python_venv_missing'
            }
            $preservationReportPath = Join-Path $resolvedOutputDir 'preservation_report.json'
            $previousEap = $ErrorActionPreference
            try {
                $ErrorActionPreference = 'Continue'
                & $pythonExe $PreservationScript 'compare-restore' '--env-file' $EnvFile '--database' $Database '--source-before' $beforeFull '--source-after' $afterFull '--output' $preservationReportPath *> $null
                $preservationCode = $LASTEXITCODE
            } finally {
                $ErrorActionPreference = $previousEap
            }
            if ($preservationCode -ne 0) {
                throw 'aggregate_preservation_check_failed'
            }
            $preservation = Get-Content -LiteralPath $preservationReportPath -Raw | ConvertFrom-Json
            $report.preservation = [ordered]@{
                status = $preservation.status
                tables_checked = $preservation.aggregate_comparison.tables_checked
                preserved_count = @($preservation.aggregate_comparison.preserved_tables).Count
                concurrent_source_activity_count = @($preservation.aggregate_comparison.concurrent_source_activity).Count
                mismatches_count = @($preservation.aggregate_comparison.mismatches).Count
                report_path = $preservationReportPath
            }
            if ($preservation.status -eq 'failed') {
                throw 'aggregate_preservation_check_failed'
            }
        }

        $report.status = 'passed'
        Write-JsonFile -Path $reportPath -Object $report
        Write-Output "Restored dump into $Database on 127.0.0.1:$Port. status=passed migration_head=$($report.migration_head) storage_mode=$StorageAttestationStatus tables=$($report.schema_objects.tables) indexes=$($report.schema_objects.indexes) constraints=$($report.schema_objects.constraints) sequences=$($report.schema_objects.sequences) triggers=$($report.schema_objects.triggers) functions=$($report.schema_objects.functions)"
        Write-Output "Restore report: $reportPath"
        if ($report.preservation) {
            Write-Output "Preservation: status=$($report.preservation.status) tables_checked=$($report.preservation.tables_checked) concurrent=$($report.preservation.concurrent_source_activity_count) mismatches=$($report.preservation.mismatches_count)"
        }
    } catch {
        $report.status = 'failed'
        $report.error = [ordered]@{
            type = 'RestoreFailed'
            stage = $stage
            reason = 'restore_failed_no_raw_output'
        }
        Write-JsonFile -Path $reportPath -Object $report
        throw "Restore failed at stage '$stage'; failed restore report written to $reportPath; raw database/Docker output suppressed."
    }
}

function Invoke-Verify {
    if (-not $OutputDir) {
        throw 'Verify requires an explicit external restricted -OutputDir.'
    }
    $productionCopy = ($Database -eq $ProductionCopyDatabase)
    $resolvedOutputDir = Assert-SafeOutputDirectory -Path $OutputDir -ProductionCopy $productionCopy
    $reportPath = Join-Path $resolvedOutputDir 'verify_report.json'
    $verification = [ordered]@{
        captured_at = (Get-Date).ToUniversalTime().ToString('o')
        status = 'failed'
        container = $ContainerName
        database = $Database
        error = $null
    }
    try {
        Assert-RehearsalEnvironment -TargetDatabase $Database
        $current = Get-RehearsalVerification -TargetDatabase $Database
        $verification = $current
        $verification['status'] = 'passed'
        if ($ExpectedMigrationHead -gt 0 -and [int]$verification.migration_head -ne $ExpectedMigrationHead) {
            $verification.status = 'failed'
            $verification['error'] = [ordered]@{ type = 'VerifyFailed'; stage = 'migration_head_check'; reason = 'migration_head_mismatch' }
            Write-JsonFile -Path $reportPath -Object $verification
            throw 'Rehearsal migration head does not match expected head; failed verify report written; raw output suppressed.'
        }
        Write-JsonFile -Path $reportPath -Object $verification
        Write-Output "Verification: database=$Database status=passed migration_head=$($verification.migration_head) migrations=$($verification.migrations_count) tables=$($verification.schema_objects.tables) indexes=$($verification.schema_objects.indexes) constraints=$($verification.schema_objects.constraints) sequences=$($verification.schema_objects.sequences) triggers=$($verification.schema_objects.triggers) functions=$($verification.schema_objects.functions)"
        Write-Output "Verify report: $reportPath"
    } catch {
        if ($verification.status -ne 'failed') {
            $verification = [ordered]@{
                captured_at = (Get-Date).ToUniversalTime().ToString('o')
                status = 'failed'
                container = $ContainerName
                database = $Database
                error = [ordered]@{ type = 'VerifyFailed'; stage = 'verification'; reason = 'verification_failed_no_raw_output' }
            }
        }
        if (-not $verification.error) {
            $verification['error'] = [ordered]@{ type = 'VerifyFailed'; stage = 'verification'; reason = 'verification_failed_no_raw_output' }
        }
        Write-JsonFile -Path $reportPath -Object $verification
        throw "Verify failed; failed verify report written to $reportPath; raw database/Docker output suppressed."
    }
}

function Invoke-Teardown {
    Assert-LocalDockerContext
    foreach ($name in @($ProxyName, $ContainerName)) {
        $exists = Invoke-Docker -DockerArgs @('container', 'inspect', $name) -AllowFailure
        if ($exists.ExitCode -eq 0) {
            $running = Invoke-Docker -DockerArgs @('inspect', '-f', '{{.State.Running}}', $name) -AllowFailure
            if ($running.Text.Trim() -eq 'true') {
                Invoke-Docker -DockerArgs @('stop', $name) | Out-Null
            }
            Invoke-Docker -DockerArgs @('rm', '-f', $name) | Out-Null
            Write-Output "Removed container $name."
        } else {
            Write-Output "Container $name was not present."
        }
    }
    if ($PurgeVolume) {
        if (Test-VolumeExists) {
            Invoke-Docker -DockerArgs @('volume', 'rm', '-f', $VolumeName) | Out-Null
            Write-Output "Removed volume $VolumeName."
        }
        foreach ($network in @($NetworkName, $EdgeNetworkName)) {
            if (Test-NetworkExists -Network $network) {
                Invoke-Docker -DockerArgs @('network', 'rm', $network) -AllowFailure | Out-Null
                Write-Output "Removed network $network if it was unused."
            }
        }
        if (Test-Path -LiteralPath $EnvFile) {
            Remove-Item -LiteralPath $EnvFile -Force
            Write-Output "Removed local rehearsal env file $EnvFile."
        }
    }
    Write-Output 'Local backup files are not removed by teardown.'
}

switch ($Action) {
    'setup' { Invoke-Setup }
    'start' {
        Assert-ContainerExists
        $dbState = Invoke-Docker -DockerArgs @('inspect', '-f', '{{.State.Running}}', $ContainerName)
        if ($dbState.Text.Trim() -ne 'true') {
            Invoke-Docker -DockerArgs @('start', $ContainerName) | Out-Null
        }
        if (-not (Test-ProxyExists)) {
            throw "Rehearsal proxy container $ProxyName does not exist. Run -Action setup first."
        }
        $proxyState = Invoke-Docker -DockerArgs @('inspect', '-f', '{{.State.Running}}', $ProxyName)
        if ($proxyState.Text.Trim() -eq 'false') {
            Invoke-Docker -DockerArgs @('start', $ProxyName) | Out-Null
        }
        Write-Output "Started $ContainerName and $ProxyName."
    }
    'stop' {
        if (Test-ProxyExists) {
            $proxyState = Invoke-Docker -DockerArgs @('inspect', '-f', '{{.State.Running}}', $ProxyName) -AllowFailure
            if ($proxyState.Text.Trim() -eq 'true') {
                Invoke-Docker -DockerArgs @('stop', $ProxyName) | Out-Null
            }
        }
        if (Test-ContainerExists) {
            $dbState = Invoke-Docker -DockerArgs @('inspect', '-f', '{{.State.Running}}', $ContainerName) -AllowFailure
            if ($dbState.Text.Trim() -eq 'true') {
                Invoke-Docker -DockerArgs @('stop', $ContainerName) | Out-Null
            }
        }
        Write-Output "Stopped $ContainerName and $ProxyName if they were running."
    }
    'status' { Invoke-Status }
    'storage-check' { Invoke-StorageCheck }
    'restore' { Invoke-Restore }
    'verify' { Invoke-Verify }
    'teardown' { Invoke-Teardown }
}
