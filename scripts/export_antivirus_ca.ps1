# Exporte vers docker/certs les autorités racines d'antivirus qui interceptent le HTTPS (certificat public, sans clé).
$out = Join-Path $PSScriptRoot "..\docker\certs"
$cas = Get-ChildItem Cert:\LocalMachine\Root |
    Where-Object { $_.Subject -match "Norton|Avast|AVG|Kaspersky|ESET|Bitdefender|Zscaler|Fortinet" }
if (-not $cas) { Write-Output "Aucune autorite d'antivirus trouvee : rien a faire."; exit 0 }
foreach ($ca in $cas) {
    $b64 = [Convert]::ToBase64String($ca.RawData, "InsertLineBreaks") -replace "`r", ""
    $pem = "-----BEGIN CERTIFICATE-----`n$b64`n-----END CERTIFICATE-----`n"
    [IO.File]::WriteAllText((Join-Path (Resolve-Path $out) "$($ca.Thumbprint).crt"), $pem)
    Write-Output "Exporte : $($ca.Subject)"
}
