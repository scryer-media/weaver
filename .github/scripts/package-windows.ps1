# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

param(
  [Parameter(Mandatory)]
  [ValidateSet("x86_64", "arm64")]
  [string]$Architecture,
  [Parameter(Mandatory)]
  [string]$BinaryDir,
  [Parameter(Mandatory)]
  [string]$Version
)

$ErrorActionPreference = "Stop"
$prefix = "weaver-windows-$Architecture"
$stage = "$prefix-stage"
New-Item -ItemType Directory -Path $stage | Out-Null
Copy-Item -LiteralPath "$BinaryDir\weaver.exe", "$BinaryDir\weaver-tray.exe", "LICENSE" -Destination $stage

# Use the same flat payload for downloads and in-app upgrades.
Compress-Archive -Path "$stage\*" -DestinationPath "$prefix.zip"
tar --create --gzip --file "$prefix-portable.tar.gz" --directory $stage weaver.exe weaver-tray.exe LICENSE
if ($LASTEXITCODE -ne 0) { throw "Failed to create the portable tarball" }

Copy-Item "server\app\weaver\resources\windows\weaver.ico" -Destination $stage
$msiArch = if ($Architecture -eq "x86_64") { "x64" } else { "arm64" }
.\packaging\windows\build-msi.ps1 -Architecture $msiArch -StageDir $stage -Version $Version `
  -OutputPath (Join-Path $PWD "$prefix.msi")
