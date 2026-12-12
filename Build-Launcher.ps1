# Builds SMW.exe (a windowless launcher that carries the SMW icon). Needs only the .NET Framework that ships with Windows.
$root = Split-Path -Parent $MyInvocation.MyCommand.Path
$csc = "$env:WINDIR\Microsoft.NET\Framework64\v4.0.30319\csc.exe"
& $csc /nologo /target:winexe /out:"$root\SMW.exe" /win32icon:"$root\assets\smw.ico" /reference:System.Windows.Forms.dll "$root\launcher\SMW.cs"
if ($LASTEXITCODE -eq 0) { Write-Host "Built $root\SMW.exe" }
