# Lance ParkSense apres un simple telechargement du ZIP. Peut etre relance sans risque.
#   lancer.cmd              capteurs reels de Melbourne, un releve par minute
#   lancer.cmd -AvecNiFi    memes capteurs, lus par NiFi (745 Mo de plus a telecharger)
# Sans accents : Windows PowerShell 5 lit mal les fichiers UTF-8.
param([switch]$AvecNiFi)
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
function Stop-IfFailed($message) { if ($LASTEXITCODE -ne 0) { Write-Host "ECHEC : $message" -ForegroundColor Red; exit 1 } }

# 1. Configuration : chaque poste a ses propres mots de passe
if (-not (Test-Path .env)) {
    $text = [IO.File]::ReadAllText("$PSScriptRoot\.env.example")
    $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
    $text = [regex]::Replace($text, '(?m)^(\w+)=__GENERE__', {
        param($m)
        $key = $m.Groups[1].Value
        if ($key -eq "AIRFLOW_FERNET_KEY") {
            $b = New-Object byte[] 32; $rng.GetBytes($b)
            $value = [Convert]::ToBase64String($b).Replace("+", "-").Replace("/", "_")
        } else {
            $b = New-Object byte[] 16; $rng.GetBytes($b)
            $value = [BitConverter]::ToString($b).Replace("-", "").ToLower()
        }
        "$key=$value"
    })
    [IO.File]::WriteAllText("$PSScriptRoot\.env", $text)
    Write-Host ".env cree avec des mots de passe aleatoires."
}

# 2. Images et services
docker version --format "Docker {{.Server.Version}}"
Stop-IfFailed "ouvrir Docker Desktop, attendre qu'il soit pret, puis relancer."
$profiles = "--profile", "orchestration", "--profile", "restitution", "--profile", "direct"
$build = "bronze-stream", "connect", "airflow", "superset"
$services = "connect-init", "bronze-stream", "quality-docs", "mlflow", "airflow", "superset", "kafka-exporter", "prometheus", "grafana"
if ($AvecNiFi) { $build += "nifi"; $services += "nifi-init" } else { $services += "capteurs" }
Write-Host "Construction des images : long la premiere fois."
docker compose @profiles build @build
Stop-IfFailed "construction des images. Si le message parle de certificat, voir docker/certs/README.md"
docker compose @profiles up -d @services
Stop-IfFailed "demarrage des services."

# 3. Chaine quotidienne. Un premier releve doit etre arrive avant
Write-Host "Attente d'Airflow..."
$ready = $false
foreach ($i in 1..60) {
    if ((docker compose --profile orchestration exec -T airflow airflow dags list) -match "parksense_quotidien") { $ready = $true; break }
    Start-Sleep 5
}
if (-not $ready) { Write-Host "ECHEC : Airflow ne repond pas. Voir : docker compose --profile orchestration logs airflow" -ForegroundColor Red; exit 1 }
docker compose --profile orchestration exec -T airflow airflow dags unpause parksense_quotidien | Out-Null
Stop-IfFailed "activation de la chaine quotidienne."

Write-Host ""
Write-Host "ParkSense est lance. Les premiers graphiques arrivent en 15 a 20 minutes." -ForegroundColor Green
Write-Host "Les donnees sont reelles : l'historique commence au premier lancement et grandit tant que ParkSense tourne."
Write-Host "Pour actualiser les graphiques : dans Airflow, relancer parksense_quotidien."
Write-Host "  Superset  http://localhost:18088/superset/dashboard/parksense/   admin / SUPERSET_ADMIN_PASSWORD"
Write-Host "  Airflow   http://localhost:18080                                 admin / AIRFLOW_ADMIN_PASSWORD"
Write-Host "  Grafana   http://localhost:13000/d/parksense-exploitation        admin / GRAFANA_ADMIN_PASSWORD"
Write-Host "  MLflow    http://localhost:15000"
Write-Host "Les mots de passe sont dans le fichier .env de ce dossier."
