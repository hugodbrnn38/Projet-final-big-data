#requires -Version 5.1
[CmdletBinding()]
param(
    [Parameter(Mandatory, Position = 0)]
    [ValidateSet('Initialiser', 'Charger', 'Demo')]
    [string]$Action,

    [string]$Du = '2026-04-24',
    [string]$Au = '2026-05-01',
    [ValidateRange(0.01, 1000000)]
    [double]$Acceleration = 60,
    [ValidateRange(0, 100)]
    [double]$RetardPct = 2
)

$ErrorActionPreference = 'Stop'
$topic = 'courses'
$partitions = 6

function Invoke-Compose {
    & docker compose @args
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose a échoué (code $LASTEXITCODE) : $($args -join ' ')"
    }
}

Push-Location -LiteralPath $PSScriptRoot
try {
    switch ($Action) {
        'Initialiser' {
            Invoke-Compose up -d --build
            Invoke-Compose exec -T outils python 00_verifier_donnees.py

            $topicArgs = @(
                'exec', '-T', 'kafka', '/opt/kafka/bin/kafka-topics.sh',
                '--bootstrap-server', 'kafka:9092', '--create', '--if-not-exists',
                '--topic', $topic, '--partitions', $partitions, '--replication-factor', '1'
            )
            for ($attempt = 1; $attempt -le 3; $attempt++) {
                & docker compose @topicArgs
                if ($LASTEXITCODE -eq 0) { break }
                if ($attempt -eq 3) {
                    throw "Impossible de créer le topic $topic. Consultez docker compose logs kafka."
                }
                Start-Sleep -Seconds 3
            }

            $description = Invoke-Compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic $topic
            if (($description -join "`n") -notmatch "PartitionCount:\s+$partitions\b") {
                throw "Le topic $topic doit avoir $partitions partitions."
            }
            Invoke-Compose exec spark spark-submit 02_flux_archivage.py
        }
        'Charger' {
            $offsets = @(Invoke-Compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic $topic --time -1)
            if ($offsets.Count -ne $partitions -or @($offsets -notmatch '^courses:[0-5]:0$').Count -ne 0) {
                throw "Le chargement exige un topic courses vide à six partitions. Ne republiez pas l'historique sur un topic déjà utilisé."
            }
            Invoke-Compose exec outils python 01_producteur.py --mode historique --du 2026-04-01 --au 2026-04-24
        }
        'Demo' {
            $culture = [System.Globalization.CultureInfo]::InvariantCulture
            Invoke-Compose exec outils python 01_producteur.py --mode demo --du $Du --au $Au --acceleration ($Acceleration.ToString($culture)) --retard-pct ($RetardPct.ToString($culture))
        }
    }
}
finally {
    Pop-Location
}

