<#
.SYNOPSIS
    Creates the Kloud Kart analytics tables by applying sql\*.sql in name order.

.DESCRIPTION
    Each file runs through psql inside the db container, in its own transaction,
    and the script stops at the first error. No password is used: psql connects
    over the container's local socket, as the user and database set in the
    container from .env. Safe to re-run: every file uses IF NOT EXISTS,
    CREATE OR REPLACE or ON CONFLICT.

.PARAMETER Reset
    Drops every pipeline table first, then recreates them. Deletes all loaded
    data. Asks for confirmation. Clear the Spark checkpoint too before
    restarting the job, or Spark will skip files it has already processed.

.EXAMPLE
    .\scripts\init_db.ps1

.EXAMPLE
    .\scripts\init_db.ps1 -Reset
#>
[CmdletBinding()]
param(
    [switch]$Reset
)

# docker does not throw when it fails, so $LASTEXITCODE is checked after each call.
$ErrorActionPreference = 'Continue'

# Windows PowerShell 5.1 sends text to programs as ASCII by default; send UTF-8.
$OutputEncoding = New-Object System.Text.UTF8Encoding $false

# psql inside the db container:
#   -X                    ignore any personal psql settings
#   -q                    don't print "CREATE TABLE" for every statement
#   ON_ERROR_STOP=1       stop at the first error
#   --single-transaction  each file is all or nothing
#   -f -                  read the SQL from standard input
# $POSTGRES_USER and $POSTGRES_DB are filled in by the container's shell, from
# .env, so this script holds no names or passwords. PGOPTIONS hides the
# "already exists, skipping" notices on re-runs.
# No double quotes inside this string: Windows PowerShell 5.1 passes them to
# docker incorrectly.
$psqlCommand = 'PGOPTIONS=''-c client_min_messages=warning'' psql -X -q -v ON_ERROR_STOP=1 --single-transaction -U $POSTGRES_USER -d $POSTGRES_DB -f -'

function Invoke-Sql {
    param(
        [Parameter(Mandatory)][string]$Sql,
        [Parameter(Mandatory)][string]$Label
    )
    Write-Host "-> $Label"
    $Sql | docker compose exec -T db sh -c $psqlCommand
    if ($LASTEXITCODE -ne 0) {
        throw "psql failed on $Label (exit code $LASTEXITCODE). Nothing after it was applied."
    }
}

$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repoRoot
try {
    docker compose exec -T db pg_isready -q
    if ($LASTEXITCODE -ne 0) {
        throw 'The database container is not ready. Start it with: docker compose up -d'
    }

    if ($Reset) {
        Write-Warning 'Reset drops every pipeline table: all events, quarantine rows, scoreboard counts and metrics are deleted.'
        $answer = Read-Host 'Type RESET to continue'
        if ($answer -ne 'RESET') {
            Write-Host 'Cancelled. Nothing was changed.'
            return
        }
        Invoke-Sql -Label 'reset: drop all pipeline tables' -Sql @'
DROP VIEW  IF EXISTS file_latency, scoreboard_by_minute;
DROP TABLE IF EXISTS pipeline_file_metrics, pipeline_metrics, scoreboard,
                     quarantine, raw_events, product_catalog, categories;
'@
    }

    # Only the top level of sql\, in name order (005, 010, 020, ...).
    $files = Get-ChildItem -Path (Join-Path $repoRoot 'sql') -Filter '*.sql' -File | Sort-Object Name
    if (-not $files) {
        throw 'No .sql files found in the sql folder.'
    }
    foreach ($file in $files) {
        # -Raw reads the whole file as one text; it also drops the byte-order
        # mark that Out-File adds, which psql would not understand.
        $sql = Get-Content -Path $file.FullName -Raw -Encoding UTF8
        Invoke-Sql -Sql $sql -Label $file.Name
    }

    Write-Host ''
    Invoke-Sql -Label 'check the result' -Sql @'
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM product_catalog) THEN
        RAISE EXCEPTION 'product_catalog is empty. Is sql/055_product_catalog_data.sql missing?';
    END IF;
END $$;

SELECT 'categories'            AS table_name, count(*) AS row_count FROM categories
UNION ALL SELECT 'product_catalog',       count(*) FROM product_catalog
UNION ALL SELECT 'raw_events',            count(*) FROM raw_events
UNION ALL SELECT 'quarantine',            count(*) FROM quarantine
UNION ALL SELECT 'scoreboard',            count(*) FROM scoreboard
UNION ALL SELECT 'pipeline_metrics',      count(*) FROM pipeline_metrics
UNION ALL SELECT 'pipeline_file_metrics', count(*) FROM pipeline_file_metrics;
'@
    Write-Host 'Database is ready.'
}
finally {
    Pop-Location
}