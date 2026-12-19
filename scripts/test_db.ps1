<#
.SYNOPSIS
    Runs the database tests: every sql\tests\*.sql, in name order.

.DESCRIPTION
    Each test file runs through psql inside the db container. The test files
    manage their own transaction and end in ROLLBACK, so they leave no trace
    and are safe to run on a database that already holds real data. Run
    scripts\init_db.ps1 first so the tables exist.

    No password is used: psql connects over the container's local socket, as
    the user and database set in the container from .env.

    A test file fails if psql exits with an error, which the test files cause
    on purpose when any test fails. Every file is run; the script then exits
    with code 1 if any of them failed, naming each one.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File .\scripts\test_db.ps1

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File .\scripts\test_db.ps1 | Out-File -Encoding utf8 evidence\phase2\constraint_tests.txt

    Saves the output as evidence. Out-File -Encoding utf8 is used instead of
    ">" because ">" in Windows PowerShell writes UTF-16.
#>
[CmdletBinding()]
param()

# docker does not throw when it fails, so $LASTEXITCODE is checked after each call.
$ErrorActionPreference = 'Continue'

# Windows PowerShell 5.1 sends text to programs as ASCII by default; send UTF-8.
$OutputEncoding = New-Object System.Text.UTF8Encoding $false

# psql inside the db container:
#   -X               ignore any personal psql settings
#   -q               don't print "BEGIN", "DO" and the like for every statement
#                    (query results, notices and errors are still printed)
#   ON_ERROR_STOP=1  stop at the first error and exit with an error code
#   -f -             read the SQL from standard input
#   2>&1             send notices and errors to standard output with the
#                    results, so they appear in order and in saved evidence
# No --single-transaction: each test file manages its own transaction.
# $POSTGRES_USER and $POSTGRES_DB are filled in by the container's shell, from
# .env, so this script holds no names or passwords.
# No double quotes inside this string: Windows PowerShell 5.1 passes them to
# docker incorrectly.
$psqlCommand = 'psql -X -q -v ON_ERROR_STOP=1 -U $POSTGRES_USER -d $POSTGRES_DB -f - 2>&1'

$exitCode = 0
$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repoRoot
try {
    docker compose exec -T db pg_isready -q
    if ($LASTEXITCODE -ne 0) {
        Write-Output 'The database container is not ready. Start it with: docker compose up -d'
        exit 1
    }

    # Only sql\tests\, in name order.
    $files = Get-ChildItem -Path (Join-Path $repoRoot 'sql\tests') -Filter '*.sql' -File | Sort-Object Name
    if (-not $files) {
        Write-Output 'No .sql files found in the sql\tests folder.'
        exit 1
    }

    $failedFiles = @()
    foreach ($file in $files) {
        Write-Output "-> $($file.Name)"
        # -Raw reads the whole file as one text; it also drops the byte-order
        # mark that Out-File adds, which psql would not understand.
        $sql = Get-Content -Path $file.FullName -Raw -Encoding UTF8
        $sql | docker compose exec -T db sh -c $psqlCommand
        if ($LASTEXITCODE -ne 0) {
            Write-Output "FAILED: $($file.Name) (psql exit code $LASTEXITCODE)"
            $failedFiles += $file.Name
        }
        Write-Output ''
    }

    if ($failedFiles.Count -gt 0) {
        Write-Output "$($failedFiles.Count) of $($files.Count) test file(s) failed: $($failedFiles -join ', ')"
        $exitCode = 1
    }
    else {
        Write-Output "All $($files.Count) test file(s) passed."
    }
}
finally {
    Pop-Location
}
exit $exitCode
