#requires -Version 5.1
<#
.SYNOPSIS
    Réimporte tableau/kibana/tableau_de_bord.ndjson dans Kibana (overwrite=true).

.DESCRIPTION
    Windows PowerShell 5.1 n'a pas Invoke-RestMethod -Form : l'envoi multipart passe
    par System.Net.Http. Lancer preparer_kibana.ps1 avant, pour que les alias existent.

.EXAMPLE
    .\tableau\kibana\importer_kibana.ps1
#>
[CmdletBinding()]
param(
    [string]$Kibana = 'http://localhost:5601',
    [string]$Fichier = (Join-Path $PSScriptRoot 'tableau_de_bord.ndjson')
)

$ErrorActionPreference = 'Stop'
if (-not (Test-Path -LiteralPath $Fichier)) { throw "Fichier introuvable : $Fichier" }

Add-Type -AssemblyName System.Net.Http
$client = New-Object System.Net.Http.HttpClient
try {
    $client.DefaultRequestHeaders.Add('kbn-xsrf', 'true')
    $contenu = New-Object System.Net.Http.MultipartFormDataContent
    $octets = New-Object System.Net.Http.ByteArrayContent(, [System.IO.File]::ReadAllBytes($Fichier))
    $octets.Headers.ContentType = [System.Net.Http.Headers.MediaTypeHeaderValue]::Parse('application/ndjson')
    $contenu.Add($octets, 'file', [System.IO.Path]::GetFileName($Fichier))

    $reponse = $client.PostAsync("$Kibana/api/saved_objects/_import?overwrite=true", $contenu).Result
    $texte = $reponse.Content.ReadAsStringAsync().Result
    if (-not $reponse.IsSuccessStatusCode) {
        throw "Import refusé (HTTP $([int]$reponse.StatusCode)) : $texte"
    }
    $resultat = $texte | ConvertFrom-Json
    Write-Host "Import : success=$($resultat.success), objets importés=$($resultat.successCount)"
    if ($resultat.errors) {
        $resultat.errors | ForEach-Object { Write-Warning "$($_.type) $($_.id) : $($_.error.type)" }
    }
}
finally {
    $client.Dispose()
}
