param([int]$Port = 8765, [int]$Workers = 2, [string]$Db = "$PSScriptRoot/../queueflow.db")
$ErrorActionPreference = "Stop"
$python = Get-Command python -ErrorAction SilentlyContinue
if (-not $python) { throw "Python 3.10+ is required. Install from python.org and add it to PATH." }
& $python.Source "$PSScriptRoot/../app.py" --port $Port --workers $Workers --db $Db
exit $LASTEXITCODE
