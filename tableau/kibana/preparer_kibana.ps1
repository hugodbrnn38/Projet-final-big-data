#requires -Version 5.1
<#
.SYNOPSIS
    Prépare Elasticsearch et Kibana pour le tableau de bord M6 (P5), de façon idempotente.

.DESCRIPTION
    1. Alias vue_<index> -> index de démo, index réel ou index d'un essai (bascule atomique).
    2. Kibana : dateFormat:tz = America/Toronto.
    3. Cinq data views à identifiant fixe, sur les alias (override: true).
    4. Affiche les alias et les data views.

    Les data views pointent toujours sur les alias : changer de source ne demande que de
    relancer ce script, sans toucher aux visualisations ni aux tableaux de bord.

.PARAMETER Source
    demo (défaut) : <index>_demo_p5 ; reel : <index>.

.PARAMETER Suffixe
    Essai de 03 lancé avec --nom <Suffixe> : <index>_<Suffixe>. Prioritaire sur -Source.

.PARAMETER IgnorerAbsents
    Si un index cible n'existe pas (par exemple erreur_modele_<Suffixe> sans --modele),
    retire l'alias correspondant au lieu d'arrêter le script.

.EXAMPLE
    .\tableau\kibana\preparer_kibana.ps1
    .\tableau\kibana\preparer_kibana.ps1 -Source reel
    .\tableau\kibana\preparer_kibana.ps1 -Suffixe wm2 -IgnorerAbsents
#>
[CmdletBinding()]
param(
    [ValidateSet('demo', 'reel')]
    [string]$Source = 'demo',

    [ValidatePattern('^([a-z0-9][a-z0-9_-]*)?$')]
    [string]$Suffixe = '',

    [switch]$IgnorerAbsents,

    [string]$Elasticsearch = 'http://localhost:9200',
    [string]$Kibana = 'http://localhost:5601'
)

$ErrorActionPreference = 'Stop'
$Utf8 = New-Object System.Text.UTF8Encoding($false)

function Invoke-Json {
    <# Requête JSON encodée en UTF-8 (Windows PowerShell 5.1 encode sinon en ISO-8859-1). #>
    param([string]$Methode, [string]$Url, $Corps = $null, [switch]$Kbn)
    $parametres = @{ Method = $Methode; Uri = $Url; ContentType = 'application/json; charset=utf-8' }
    if ($Kbn) { $parametres.Headers = @{ 'kbn-xsrf' = 'true' } }
    if ($null -ne $Corps) {
        $json = ConvertTo-Json -InputObject $Corps -Depth 20 -Compress
        $parametres.Body = $Utf8.GetBytes($json)
    }
    Invoke-RestMethod @parametres
}

$Index = [ordered]@{
    'indicateurs_15min' = 'debut'
    'indicateur_mandat' = 'debut'
    'erreur_modele'     = 'debut'
    'latence'           = 'ts'
    'progression'       = 'ts'
}

function Get-Cible([string]$nom) {
    if ($Suffixe) { return "${nom}_$Suffixe" }
    if ($Source -eq 'demo') { return "${nom}_demo_p5" }
    return $nom
}

# ---------------------------------------------------------------------------
# 1. Alias : une seule requête POST /_aliases pour les cinq bascules (atomique)
# ---------------------------------------------------------------------------
Write-Host "== 1. Alias (source : $(if ($Suffixe) { "essai $Suffixe" } else { $Source }))"

$existants = @(Invoke-Json GET "$Elasticsearch/_cat/indices?format=json&h=index&expand_wildcards=open" |
               ForEach-Object { $_.index })

# Index actuellement derrière chaque alias vue_*
$aliasActuels = @{}
$reponse = Invoke-Json GET "$Elasticsearch/_alias/vue_*"
foreach ($propriete in $reponse.PSObject.Properties) {
    foreach ($a in $propriete.Value.aliases.PSObject.Properties.Name) {
        if (-not $aliasActuels.ContainsKey($a)) { $aliasActuels[$a] = @() }
        $aliasActuels[$a] += $propriete.Name
    }
}

$absents = @($Index.Keys | ForEach-Object { Get-Cible $_ } | Where-Object { $existants -notcontains $_ })
if ($absents.Count -gt 0 -and -not $IgnorerAbsents) {
    throw "Index cibles absents : $($absents -join ', '). Aucun alias modifié. " +
          "Relancer avec -IgnorerAbsents pour retirer seulement ces alias."
}

$actions = New-Object System.Collections.ArrayList
foreach ($nom in $Index.Keys) {
    $alias = "vue_$nom"
    $cible = Get-Cible $nom
    $actuels = @($aliasActuels[$alias] | Where-Object { $_ })
    foreach ($ancien in $actuels) {
        if ($ancien -ne $cible -or $absents -contains $cible) {
            [void]$actions.Add(@{ remove = @{ index = $ancien; alias = $alias } })
        }
    }
    if ($absents -contains $cible) {
        Write-Warning "$cible absent : alias $alias retiré."
    } elseif ($actuels -notcontains $cible) {
        [void]$actions.Add(@{ add = @{ index = $cible; alias = $alias } })
    }
}

if ($actions.Count -gt 0) {
    Invoke-Json POST "$Elasticsearch/_aliases" @{ actions = $actions.ToArray() } | Out-Null
    Write-Host "   $($actions.Count) action(s) appliquée(s) en une requête."
} else {
    Write-Host '   Alias déjà à jour : aucune modification.'
}

# ---------------------------------------------------------------------------
# 2. Fuseau d'affichage de Kibana
# ---------------------------------------------------------------------------
Write-Host '== 2. Kibana : dateFormat:tz = America/Toronto'
Invoke-Json POST "$Kibana/api/kibana/settings" @{ changes = @{ 'dateFormat:tz' = 'America/Toronto' } } -Kbn | Out-Null

# ---------------------------------------------------------------------------
# 3. Data views (identifiants fixes : les visualisations y font référence)
# ---------------------------------------------------------------------------
function New-Produit([string]$a, [string]$b) {
    <# Champ calculé a × b, émis seulement si les deux valeurs sont présentes. #>
    @{
        type   = 'double'
        script = @{
            source = "if (doc['$a'].size() != 0 && doc['$b'].size() != 0) { emit(doc['$a'].value * doc['$b'].value); }"
        }
    }
}

$DataViews = @(
    @{ id = 'p5-indicateurs-15min'; nom = 'Indicateurs 15 min'; alias = 'vue_indicateurs_15min'; temps = 'debut'
       runtime = @{} }
    @{ id = 'p5-indicateur-mandat'; nom = "Indicateur M6 $([char]0x2013) qualit$([char]0x00E9) de service"
       alias = 'vue_indicateur_mandat'; temps = 'debut'
       runtime = @{
           vitesse_x_valides = New-Produit 'vitesse_moy_kmh' 'nb_vitesses_valides'
           duree_x_courses   = New-Produit 'duree_moy_min' 'nb_courses'
       } }
    @{ id = 'p5-erreur-modele'; nom = "Erreur du mod$([char]0x00E8)le"; alias = 'vue_erreur_modele'; temps = 'debut'
       runtime = @{
           exactitude_x_courses = New-Produit 'exactitude' 'nb_courses'
           prediction_x_courses = New-Produit 'prediction_moy' 'nb_courses'
           cible_x_courses      = New-Produit 'cible_reelle_moy' 'nb_courses'
       } }
    @{ id = 'p5-latence'; nom = 'Latence'; alias = 'vue_latence'; temps = 'ts'; runtime = @{} }
    @{ id = 'p5-progression'; nom = 'Progression'; alias = 'vue_progression'; temps = 'ts'; runtime = @{} }
)

Write-Host '== 3. Data views'
foreach ($dv in $DataViews) {
    $corps = @{
        override  = $true
        data_view = @{
            id              = $dv.id
            name            = $dv.nom
            title           = $dv.alias
            timeFieldName   = $dv.temps
            runtimeFieldMap = $dv.runtime
        }
    }
    Invoke-Json POST "$Kibana/api/data_views/data_view" $corps -Kbn | Out-Null
    Write-Host "   $($dv.id) OK"
}

# ---------------------------------------------------------------------------
# 4. Bilan
# ---------------------------------------------------------------------------
Write-Host '== 4. Alias'
(Invoke-WebRequest -UseBasicParsing "$Elasticsearch/_cat/aliases/vue_*?v&h=alias,index&s=alias").Content | Write-Host

Write-Host '== 4. Data views'
$DataViews | ForEach-Object {
    $v = (Invoke-Json GET "$Kibana/api/data_views/data_view/$($_.id)").data_view
    [pscustomobject]@{
        id      = $v.id
        nom     = $v.name
        index   = $v.title
        temps   = $v.timeFieldName
        runtime = (@($v.runtimeFieldMap.PSObject.Properties.Name) -join ', ')
    }
} | Format-Table -AutoSize | Out-String -Width 200 | Write-Host
