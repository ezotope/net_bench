param(
    [Parameter(Mandatory = $true, Position = 0)][string]$Path,
    [string]$Output,
    [string]$MainFont = "Times New Roman",
    [string]$MonoFont = "Consolas",
    [string]$FontSize = "12pt",
    [string]$Margin   = "2cm",
    [switch]$NoToc
)

$ErrorActionPreference = "Stop"

foreach ($tool in @("pandoc", "xelatex")) {
    if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) {
        Write-Error "$tool not found in PATH. Install it and reopen the terminal."
    }
}

function Convert-One([string]$InFile, [string]$OutFile) {
    $args = @(
        $InFile,
        "--from", "markdown+smart",
        "--pdf-engine=xelatex",
        "--variable", "mainfont=$MainFont",
        "--variable", "monofont=$MonoFont",
        "--variable", "fontsize=$FontSize",
        "--variable", "geometry:margin=$Margin",
        "--variable", "lang=ru",
        "--variable", "colorlinks=true",
        "--variable", "linkcolor=blue",
        "--variable", "urlcolor=blue",
        "--syntax-highlighting=none",
        "--resource-path", (Split-Path -Parent $InFile),
        "-o", $OutFile
    )
    if (-not $NoToc) { $args += "--toc" }

    & pandoc @args
    if ($LASTEXITCODE -ne 0) { throw "pandoc failed on $InFile" }
    Write-Host "OK: $InFile -> $OutFile"
}

$item = Get-Item -LiteralPath $Path

if ($item.PSIsContainer) {
    $files = Get-ChildItem -LiteralPath $item.FullName -Filter *.md -File
    if (-not $files) { Write-Error "No .md files in $($item.FullName)" }
    foreach ($f in $files) {
        Convert-One $f.FullName ([IO.Path]::ChangeExtension($f.FullName, ".pdf"))
    }
}
else {
    if (-not $Output) { $Output = [IO.Path]::ChangeExtension($item.FullName, ".pdf") }
    Convert-One $item.FullName $Output
}
