# SPDX-License-Identifier: MIT
# Gives the later steps of a job the tools of Visual Studio, with clang-cl or cl
# as the compiler.
param([Parameter(Mandatory)][ValidateSet("clang-cl", "cl")][string]$Compiler)
$ErrorActionPreference = "Stop"

$where = "${env:ProgramFiles(x86)}\Microsoft Visual Studio\Installer\vswhere.exe"
$part = if ($Compiler -eq "cl") { "VC.Tools.x86.x64" } else { "VC.Llvm.Clang" }
$root = & $where -latest -products * -property installationPath `
    -requires "Microsoft.VisualStudio.Component.$part"
if (-not $root) { throw "no Visual Studio with $part" }

$before = @{}
Get-ChildItem env: | ForEach-Object { $before[$_.Name] = $_.Value }
$after = cmd /c "`"$root\VC\Auxiliary\Build\vcvars64.bat`" >nul && set"
if (-not ($after -match "^VCToolsInstallDir=")) { throw "vcvars64.bat failed" }
$after | ForEach-Object {
    $name, $value = $_ -split "=", 2
    if ($name -and $before[$name] -ne $value) {
        "$name=$value" | Add-Content -Encoding utf8 $env:GITHUB_ENV
    }
}
$path = $Compiler
if ($Compiler -eq "clang-cl") { $path = "$root\VC\Tools\Llvm\x64\bin\clang-cl.exe" }
"CC=$path", "CXX=$path" | Add-Content -Encoding utf8 $env:GITHUB_ENV
