# Build the Conductor web dashboard frontend (Windows / PowerShell).
#
# Regenerates the committed `conductor/web/dist` bundle that is shipped inside
# the Python package (see `[tool.setuptools.package-data]`). Run this whenever
# the React sources in `conductor/web/src` change.
#
# Usage (from the repository root):
#
#     pwsh scripts/build_frontend.ps1
#
# Requires Node.js (v18+). On Unix-like systems use `scripts/build_frontend.sh`.

$ErrorActionPreference = "Stop"

$webDir = Join-Path (Split-Path -Parent $PSScriptRoot) "conductor" "web"
Set-Location $webDir

npm ci
npm run build

Write-Host "Frontend built into conductor/web/dist."
