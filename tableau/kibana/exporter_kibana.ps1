#requires -Version 5.1
<#
.SYNOPSIS
    Exporte les data views, les visualisations Lens et les tableaux de bord de Kibana
    vers tableau/kibana/tableau_de_bord.ndjson (références incluses).

.EXAMPLE
    .\tableau\kibana\exporter_kibana.ps1
#>
[CmdletBinding()]
param(
    [string]$Kibana = 'http://localhost:5601',
    [string]$Fichier = (Join-Path $PSScriptRoot 'tableau_de_bord.ndjson')
)

$ErrorActionPreference = 'Stop'
$Utf8 = New-Object System.Text.UTF8Encoding($false)

$corps = @{
    type                  = @('index-pattern', 'lens', 'dashboard')
    includeReferencesDeep = $true
    excludeExportDetails  = $false
}
$json = ConvertTo-Json -InputObject $corps -Depth 5 -Compress

# -OutFile écrit les octets reçus tels quels : l'UTF-8 de Kibana est conservé.
Invoke-WebRequest -UseBasicParsing -Method Post -Uri "$Kibana/api/saved_objects/_export" `
    -Headers @{ 'kbn-xsrf' = 'true' } -ContentType 'application/json; charset=utf-8' `
    -Body $Utf8.GetBytes($json) -OutFile $Fichier

# La dernière ligne est le résumé de l'export (exportedCount, missingRefCount...).
$lignes = [System.IO.File]::ReadAllLines($Fichier, $Utf8)
$resume = $lignes[-1] | ConvertFrom-Json
$objets = @()
if ($lignes.Count -gt 1) {
    $objets = $lignes[0..($lignes.Count - 2)] | ForEach-Object { ($_ | ConvertFrom-Json).type }
}
Write-Host "Export : $Fichier"
Write-Host "  objets exportés : $($resume.exportedCount)"
$objets | Group-Object | ForEach-Object { Write-Host "    $($_.Name) : $($_.Count)" }
if ($resume.missingRefCount -gt 0) {
    Write-Warning "$($resume.missingRefCount) référence(s) manquante(s) : $($resume.missingReferences | ConvertTo-Json -Compress)"
}
