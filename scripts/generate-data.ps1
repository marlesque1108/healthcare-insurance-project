<#
.SYNOPSIS
  Optional - regenerates the synthetic payer data into data/landing (the course data pack already contains it).
  Needs Python 3.9+ only (no packages). The same seed always produces the same data.

.EXAMPLE
  ./scripts/generate-data.ps1
  ./scripts/generate-data.ps1 -Seed 2026   # a different, equally valid dataset (answer key numbers will change)
#>
[CmdletBinding()]
param([int]$Seed = 2025)
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$python = (Get-Command python -ErrorAction SilentlyContinue).Source
if (-not $python) { throw 'Python not found. Install with: winget install Python.Python.3.12' }
& $python (Join-Path $root 'datagen/generate_payer_data.py') (Join-Path $root 'data') --seed $Seed
if ($LASTEXITCODE -ne 0) { throw 'Data generation failed' }
Get-ChildItem (Join-Path $root 'data/landing') -Directory | ForEach-Object {
    '{0,-18} {1,3} files' -f $_.Name, (Get-ChildItem $_.FullName -File).Count }
