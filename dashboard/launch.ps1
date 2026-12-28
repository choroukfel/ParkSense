# Depuis n'importe quel dossier, retrouver les dépendances locales et lancer sur cette machine uniquement.
$root = Split-Path -Parent $PSScriptRoot
$charts = Join-Path $root "data/tmp/charts"
if (Test-Path $charts) { $env:PYTHONPATH = "$charts;$env:PYTHONPATH" }
# Les dépendances locales se trouvent dans le dépôt. Un rechargement partiel de
# Matplotlib peut laisser Figure et Artist dans deux versions différentes en mémoire.
python -m streamlit run "$PSScriptRoot/app.py" --server.fileWatcherType=none --server.address=127.0.0.1 --server.port=8501 --server.headless=true --browser.gatherUsageStats=false --theme.base=light --theme.primaryColor="#007d74" --theme.textColor="#142f43" --theme.secondaryBackgroundColor="#edf4f5"
