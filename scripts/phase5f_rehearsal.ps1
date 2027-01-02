# backend/scripts/phase5f_rehearsal.ps1
#
# Isolated production-copy rehearsal environment helper (Phase 5F.1B.7).
# Provisions a separate PostgreSQL container/volume/network on a dedicated
# loopback port for a restored production database copy, and verifies or
# restores a local dump into it. It never touches dba_postgres_test, never
# prints credentials, and refuses port 5432 and non-rehearsal database names.
#
# ASCII-only on purpose: Windows PowerShell 5.1 reads BOM-less scripts using
# the system ANSI code page.

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('setup', 'start', 'stop', 'status', 'restore', 'verify', 'teardown')]
    [string]$Action,

    [string]$Image = 'postgres:18',

    [ValidateRange(1024, 65535)]
    [int]$Port = 55432,

    [string]$Database = 'prod_rehearsal_test',

    [string]$EnvFile = '',

    [string]$DumpPath = '',

    [string]$ExpectedSha256 = '',

    [int]$ExpectedMigrationHead = 0,

    [string]$OutputDir = '',

    [switch]$PurgeVolume
)

$ErrorActionPreference = 'Stop'

$ContainerName = 'dba_prod_rehearsal_test'
$ProxyName = 'dba_prod_rehearsal_test_proxy'
$VolumeName = 'dba_prod_rehearsal_test_pgdata'
$NetworkName = 'dba_prod_rehearsal_test_net'
$EdgeNetworkName = 'dba_prod_rehearsal_test_edge_net'
$ProxyScript = Join-Path $PSScriptRoot 'phase5f_rehearsal_proxy.pl'
$DbUser = 'rehearsal_admin'

if ($Port -eq 5432) {
    throw 'Port 5432 is reserved for the existing dba_postgres_test container; choose a separate loopback port such as 55432.'
}
if ($Database -notmatch '^[a-z0-9_]+_rehearsal_test$') {
    throw 'Rehearsal database names must use lowercase letters, digits, underscores, and end with _rehearsal_test.'
}
if (-not $EnvFile) {
    $EnvFile = Join-Path (Split-Path -Parent $PSScriptRoot) '.env.rehearsal'
}
$EnvFile = [System.IO.Path]::GetFullPath($EnvFile)
if (-not $OutputDir) {
    $OutputDir = Join-Path (Split-Path -Parent (Split-Path -Parent $PSScriptRoot)) 'outputs\phase5f_rehearsal'
}
$OutputDir = [System.IO.Path]::GetFullPath($OutputDir)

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
        $detail = ($lines -join [Environment]::NewLine).Trim()
        throw "docker $($DockerArgs[0]) failed (exit $code): $detail"
    }
    return [pscustomobject]@{ ExitCode = $code; Lines = $lines; Text = ($lines -join "`n") }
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

function Test-VolumeExists {
    $result = Invoke-Docker -DockerArgs @('volume', 'inspect', $VolumeName) -AllowFailure
    return ($result.ExitCode -eq 0)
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

function Assert-ProxyRunning {
    if (-not (Test-ProxyExists)) {
        throw "Rehearsal proxy container $ProxyName does not exist. Run -Action setup first."
    }
    $state = Invoke-Docker -DockerArgs @('inspect', '-f', '{{.State.Running}}', $ProxyName)
    if ($state.Text.Trim() -ne 'true') {
        throw "Rehearsal proxy container $ProxyName is not running. Run -Action start first."
    }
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
            throw "psql failed (exit $code): $(($lines -join [Environment]::NewLine).Trim())"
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
    $parent = Split-Path -Parent $Path
    if ($parent -and -not (Test-Path -LiteralPath $parent)) {
        New-Item -ItemType Directory -Path $parent -Force | Out-Null
    }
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
    $json = $Object | ConvertTo-Json -Depth 8
    Set-Content -LiteralPath $Path -Value $json -Encoding UTF8
}

function Invoke-Setup {
    $versionResult = Invoke-Docker -DockerArgs @('version', '--format', '{{.Server.Version}}') -AllowFailure
    if ($versionResult.ExitCode -ne 0) {
        throw 'Docker engine is not available. Start Docker Desktop and retry.'
    }
    if (-not (Test-Path -LiteralPath $ProxyScript)) {
        throw "Rehearsal proxy script not found: $ProxyScript"
    }
    if (Test-ContainerExists -or (Test-ProxyExists)) {
        throw "Rehearsal containers already exist. Inspect with -Action status or remove with -Action teardown -PurgeVolume."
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
    $tempEnv = Join-Path ([System.IO.Path]::GetTempPath()) ("phase5f_rehearsal_docker_" + [Guid]::NewGuid().ToString('N') + '.env')
    try {
        Set-Content -LiteralPath $tempEnv -Value @("POSTGRES_PASSWORD=$password") -Encoding ASCII
        $previousEap = $ErrorActionPreference
        $ErrorActionPreference = 'Continue'
        try {
            & icacls $tempEnv /inheritance:r /grant:r "$($env:USERNAME):(F)" 'SYSTEM:(F)' 2>&1 | Out-Null
        } finally {
            $ErrorActionPreference = $previousEap
        }
        $dockerArgs = @(
            'run', '-d',
            '--name', $ContainerName,
            '--restart', 'no',
            '--network', $NetworkName,
            '-e', "POSTGRES_USER=$DbUser",
            '--env-file', $tempEnv,
            '-e', "POSTGRES_DB=$Database",
            '-v', "${VolumeName}:/var/lib/postgresql",
            $Image
        )
        Invoke-Docker -DockerArgs $dockerArgs | Out-Null
    } finally {
        Remove-Item -LiteralPath $tempEnv -Force -ErrorAction SilentlyContinue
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

function Invoke-Restore {
    if (-not $DumpPath) {
        throw 'Restore requires -DumpPath pointing at the verified production application dump.'
    }
    $dumpFull = [System.IO.Path]::GetFullPath($DumpPath)
    if (-not (Test-Path -LiteralPath $dumpFull -PathType Leaf)) {
        throw "Dump file not found: $dumpFull"
    }
    Assert-ContainerRunning

    $hash = (Get-FileHash -Algorithm SHA256 -LiteralPath $dumpFull).Hash.ToLowerInvariant()
    $hashVerified = $false
    if ($ExpectedSha256) {
        $normalizedExpected = $ExpectedSha256.Trim().ToLowerInvariant()
        if ($hash -ne $normalizedExpected) {
            throw "Dump SHA-256 mismatch. Expected $normalizedExpected but computed $hash. Refusing restore."
        }
        $hashVerified = $true
    } else {
        Write-Output "No -ExpectedSha256 supplied; computed dump SHA-256: $hash"
    }

    $dbExists = @(Invoke-RehearsalPsql -TargetDatabase 'postgres' -Sql "SELECT count(*) FROM pg_database WHERE datname = '$Database';")[0]
    if ($dbExists.Trim() -ne '1') {
        throw "Rehearsal database $Database does not exist in $ContainerName. Run -Action setup first or create the target database explicitly."
    }
    $existingObjects = @(Invoke-RehearsalPsql -TargetDatabase $Database -Sql "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relkind IN ('r','p','S','v','m','f');")[0]
    if ($existingObjects.Trim() -ne '0') {
        throw "Rehearsal database $Database is not empty (public objects: $($existingObjects.Trim())). Use a fresh container/volume or drop and recreate the target database before restore."
    }
    # pg_dump --schema=public includes CREATE SCHEMA public; remove the empty
    # schema so the dump recreates it cleanly under --exit-on-error.
    Invoke-RehearsalPsql -TargetDatabase $Database -Sql 'DROP SCHEMA IF EXISTS public CASCADE;' | Out-Null

    $dumpDirectory = Split-Path -Parent $dumpFull
    $dumpName = Split-Path -Leaf $dumpFull
    $password = Get-RehearsalDbPassword
    $previous = $env:PGPASSWORD
    $started = Get-Date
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
        $code = $restoreResult.ExitCode
        if ($code -ne 0) {
            throw "pg_restore failed (exit $code). Recreate the isolated environment and retry. Error: $($restoreResult.Text.Trim())"
        }
    } finally {
        if ($null -eq $previous) {
            Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
        } else {
            $env:PGPASSWORD = $previous
        }
    }
    $duration = [math]::Round(((Get-Date) - $started).TotalSeconds, 3)
    $verification = Get-RehearsalVerification -TargetDatabase $Database
    $verification.checksum.sha256 = $hash
    $verification.checksum.verified = $hashVerified
    $verification['restore_duration_seconds'] = $duration
    $verification['dump_file'] = $dumpName
    $verification['dump_bytes'] = (Get-Item -LiteralPath $dumpFull).Length
    $reportPath = Join-Path $OutputDir 'restore_report.json'
    Write-JsonFile -Path $reportPath -Object $verification
    Write-Output "Restored dump into $Database on 127.0.0.1:$Port in ${duration}s."
    Write-Output "Restore verification: migration_head=$($verification.migration_head) tables=$($verification.schema_objects.tables) indexes=$($verification.schema_objects.indexes) constraints=$($verification.schema_objects.constraints) sequences=$($verification.schema_objects.sequences) triggers=$($verification.schema_objects.triggers) functions=$($verification.schema_objects.functions)"
    Write-Output "Restore report: $reportPath"
    if ($ExpectedMigrationHead -gt 0 -and [int]$verification.migration_head -ne $ExpectedMigrationHead) {
        throw "Restored migration head $($verification.migration_head) does not match expected source head $ExpectedMigrationHead."
    }
}

function Invoke-Verify {
    Assert-ContainerRunning
    $verification = Get-RehearsalVerification -TargetDatabase $Database
    $reportPath = Join-Path $OutputDir 'verify_report.json'
    Write-JsonFile -Path $reportPath -Object $verification
    Write-Output "Verification: database=$Database migration_head=$($verification.migration_head) migrations=$($verification.migrations_count) tables=$($verification.schema_objects.tables) indexes=$($verification.schema_objects.indexes) constraints=$($verification.schema_objects.constraints) sequences=$($verification.schema_objects.sequences) triggers=$($verification.schema_objects.triggers) functions=$($verification.schema_objects.functions)"
    Write-Output "Verify report: $reportPath"
    if ($ExpectedMigrationHead -gt 0 -and [int]$verification.migration_head -ne $ExpectedMigrationHead) {
        throw "Rehearsal migration head $($verification.migration_head) does not match expected head $ExpectedMigrationHead."
    }
}

function Invoke-Teardown {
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
    'restore' { Invoke-Restore }
    'verify' { Invoke-Verify }
    'teardown' { Invoke-Teardown }
}
