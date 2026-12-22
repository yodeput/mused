# Cross-platform Windows PowerShell installer for mused.
# Usage:
#   irm https://raw.githubusercontent.com/yodeput/mused/main/install.ps1 | iex
#   .\install.ps1 -Canary
#   .\install.ps1 -Version v0.1.0
#   .\install.ps1 -DryRun

[CmdletBinding()]
param(
    [switch]$Canary,
    [string]$Version = "",
    [switch]$DryRun,
    [Alias("y")]
    [switch]$Yes,
    [Alias("h")]
    [switch]$Help
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

try {
    [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12
} catch {
    # Ignore on runtimes where ServicePointManager is unsupported.
}

$Repo = "yodeput/mused"
$GitHubApiBase = "https://api.github.com/repos/$Repo"
$CanarySpec = "git+https://github.com/$Repo@main"
$UvInstallUrl = "https://astral.sh/uv/install.ps1"
$UserAgent = "mused-installer"

function Show-Usage {
    Write-Output @"
mused installer (Windows PowerShell)

Usage:
  install.ps1 [-Canary] [-Version <tag>] [-DryRun] [-Yes] [-Help]

Options:
  -Canary            Install latest development build from main ($CanarySpec)
  -Version <tag>     Install a specific GitHub Release tag (for example: v0.1.0)
  -DryRun            Print planned installation steps without modifying the system
  -Yes, -y           Accept the unofficial Meta AI / Muse disclaimer without prompting
  -Help, -h          Show this help message and exit

Environment variables:
  GITHUB_TOKEN            Optional GitHub token sent only to GitHub API requests
  MUSED_ACCEPT_DISCLAIMER Set to 1 to accept the disclaimer non-interactively
"@
}

function Show-Banner {
    Write-Output @"
███    ███ ██    ██ ███████ ███████ ██████  
████  ████ ██    ██ ██      ██      ██   ██ 
██ ████ ██ ██    ██ ███████ █████   ██   ██ 
██  ██  ██ ██    ██      ██ ██      ██   ██ 
██      ██  ██████  ███████ ███████ ██████  
"@
}

function Show-Disclaimer {
    Show-Banner
    Write-Output ""
    Write-Output @"
DISCLAIMER:
mused is an unofficial, independent open-source project and is NOT affiliated
with, endorsed by, or officially supported by Meta AI or muse.ai.
It uses Muse's unversioned web protocol with your own authenticated session
cookies. Using unofficial third-party tools may violate Meta AI / muse.ai
terms of service and could result in account restriction or banning.
Use entirely at your own risk.
"@
}

function Test-DisclaimerPreAccepted {
    if ($Yes) {
        return $true
    }
    $rawEnv = $env:MUSED_ACCEPT_DISCLAIMER
    if ([string]::IsNullOrWhiteSpace($rawEnv)) {
        return $false
    }
    $norm = $rawEnv.Trim().ToLowerInvariant()
    return ($norm -eq "1" -or $norm -eq "true" -or $norm -eq "yes" -or $norm -eq "y")
}

function Confirm-Disclaimer {
    Show-Disclaimer
    Write-Output ""

    if (Test-DisclaimerPreAccepted) {
        Write-Output "Disclaimer accepted."
        return
    }

    $reply = $null
    $isRedirected = $false
    try {
        $isRedirected = [Console]::IsInputRedirected
    } catch {
        $isRedirected = $false
    }

    if ($isRedirected) {
        $reply = [Console]::In.ReadLine()
    } else {
        $reply = Read-Host "Do you understand and agree to continue? [y/N]"
    }

    $normReply = if ($null -ne $reply) { $reply.Trim().ToLowerInvariant() } else { "" }
    if ($normReply -ne "y" -and $normReply -ne "yes") {
        throw "Installation aborted. You must agree to the disclaimer to continue (for non-interactive installs, pass -Yes or set MUSED_ACCEPT_DISCLAIMER=1)."
    }
}

function Add-UvSearchPaths {
    $candidates = @()
    if ($env:USERPROFILE) {
        $candidates += (Join-Path $env:USERPROFILE ".local\bin")
        $candidates += (Join-Path $env:USERPROFILE ".cargo\bin")
    }
    if ($env:LOCALAPPDATA) {
        $candidates += (Join-Path $env:LOCALAPPDATA "uv\bin")
    }

    $currentEntries = @()
    if (-not [string]::IsNullOrEmpty($env:Path)) {
        $currentEntries = @($env:Path -split ";" | Where-Object { $_ -ne "" })
    }
    foreach ($dir in $candidates) {
        if ((Test-Path -LiteralPath $dir) -and ($currentEntries -notcontains $dir)) {
            if ([string]::IsNullOrEmpty($env:Path)) {
                $env:Path = $dir
            } else {
                $env:Path = "$dir;$env:Path"
            }
            $currentEntries = @($dir) + $currentEntries
        }
    }
}

function Find-UvCommand {
    Add-UvSearchPaths
    $cmd = Get-Command uv -ErrorAction SilentlyContinue
    if ($cmd) {
        return $cmd.Source
    }
    return $null
}

function Ensure-Uv {
    $uvPath = Find-UvCommand
    if ($uvPath) {
        return $uvPath
    }

    Write-Output "uv not found on PATH. Installing uv from $UvInstallUrl..."
    $installerScript = Invoke-RestMethod -Uri $UvInstallUrl -Headers @{ "User-Agent" = $UserAgent }
    & { Set-StrictMode -Off; Invoke-Expression $installerScript }

    $uvPath = Find-UvCommand
    if (-not $uvPath) {
        throw "uv installation completed, but uv was not found on PATH. Open a new terminal and retry."
    }
    return $uvPath
}

function Get-GitHubApiHeaders {
    $headers = @{
        "Accept"               = "application/vnd.github+json"
        "X-GitHub-Api-Version" = "2022-11-28"
        "User-Agent"           = $UserAgent
    }
    if (-not [string]::IsNullOrWhiteSpace($env:GITHUB_TOKEN)) {
        $headers["Authorization"] = "Bearer $($env:GITHUB_TOKEN.Trim())"
    }
    return $headers
}

function Get-DownloadHeaders {
    return @{
        "User-Agent" = $UserAgent
    }
}

function Get-HttpStatusCode {
    param([Parameter(Mandatory = $true)]$ErrorRecord)

    try {
        if ($ErrorRecord.Exception -and $ErrorRecord.Exception.Response) {
            return [int]$ErrorRecord.Exception.Response.StatusCode
        }
    } catch {
        # Fall through to 0 when status code is unavailable.
    }
    return 0
}

function Invoke-GitHubReleaseQuery {
    param([string]$Tag)

    $headers = Get-GitHubApiHeaders
    if ([string]::IsNullOrWhiteSpace($Tag)) {
        $url = "$GitHubApiBase/releases/latest"
        Write-Output "Fetching latest GitHub Release metadata for $Repo..."
        try {
            return Invoke-RestMethod -Uri $url -Headers $headers
        } catch {
            $status = Get-HttpStatusCode -ErrorRecord $_
            if ($status -eq 403 -or $status -eq 429) {
                throw "GitHub API request failed with HTTP $status for $url. Set GITHUB_TOKEN and retry."
            }
            if ($status -eq 404) {
                throw "GitHub release not found (HTTP 404): $url"
            }
            throw "GitHub API request failed for ${url}: $($_.Exception.Message)"
        }
    }

    $trimmedTag = $Tag.Trim()
    $encodedTag = [System.Uri]::EscapeDataString($trimmedTag)
    $url = "$GitHubApiBase/releases/tags/$encodedTag"
    Write-Output "Fetching GitHub Release metadata for tag $trimmedTag..."
    try {
        return Invoke-RestMethod -Uri $url -Headers $headers
    } catch {
        $status = Get-HttpStatusCode -ErrorRecord $_
        if ($status -eq 404 -and -not ($trimmedTag.StartsWith("v") -or $trimmedTag.StartsWith("V"))) {
            $altTag = "v$trimmedTag"
            $altUrl = "$GitHubApiBase/releases/tags/$([System.Uri]::EscapeDataString($altTag))"
            try {
                return Invoke-RestMethod -Uri $altUrl -Headers $headers
            } catch {
                $altStatus = Get-HttpStatusCode -ErrorRecord $_
                if ($altStatus -eq 403 -or $altStatus -eq 429) {
                    throw "GitHub API request failed with HTTP $altStatus for $altUrl. Set GITHUB_TOKEN and retry."
                }
                throw "GitHub release not found for tag '$trimmedTag' or '$altTag'."
            }
        }
        if ($status -eq 403 -or $status -eq 429) {
            throw "GitHub API request failed with HTTP $status for $url. Set GITHUB_TOKEN and retry."
        }
        if ($status -eq 404) {
            throw "GitHub release not found (HTTP 404): $url"
        }
        throw "GitHub API request failed for ${url}: $($_.Exception.Message)"
    }
}

function Resolve-ReleaseAssets {
    param([Parameter(Mandatory = $true)]$ReleasePayload)

    $wheelName = $null
    $wheelUrl = $null
    $fallbackWheelName = $null
    $fallbackWheelUrl = $null
    $checksumsUrl = $null

    $assetsProp = $ReleasePayload.PSObject.Properties["assets"]
    $rawAssets = if ($assetsProp) { @($assetsProp.Value) } else { @() }

    foreach ($asset in $rawAssets) {
        if (-not $asset) {
            continue
        }
        $nameProp = $asset.PSObject.Properties["name"]
        $urlProp = $asset.PSObject.Properties["browser_download_url"]
        $name = if ($nameProp -and $null -ne $nameProp.Value) { ([string]$nameProp.Value).Trim() } else { "" }
        $downloadUrl = if ($urlProp -and $null -ne $urlProp.Value) { ([string]$urlProp.Value).Trim() } else { "" }
        if ([string]::IsNullOrWhiteSpace($name) -or [string]::IsNullOrWhiteSpace($downloadUrl)) {
            continue
        }
        if ($name -eq "SHA256SUMS.txt") {
            $checksumsUrl = $downloadUrl
        } elseif ($name.EndsWith(".whl")) {
            if ($name.ToLowerInvariant().Contains("mused") -and -not $wheelName) {
                $wheelName = $name
                $wheelUrl = $downloadUrl
            } elseif (-not $fallbackWheelName) {
                $fallbackWheelName = $name
                $fallbackWheelUrl = $downloadUrl
            }
        }
    }

    if (-not $wheelName -and $fallbackWheelName) {
        $wheelName = $fallbackWheelName
        $wheelUrl = $fallbackWheelUrl
    }

    return @{
        WheelName    = $wheelName
        WheelUrl     = $wheelUrl
        ChecksumsUrl = $checksumsUrl
    }
}

function Assert-SafeAssetFilename {
    param([Parameter(Mandatory = $true)][string]$Filename)

    if (
        [string]::IsNullOrWhiteSpace($Filename) -or
        $Filename -eq "." -or
        $Filename -eq ".." -or
        $Filename.Contains("/") -or
        $Filename.Contains("\") -or
        ([System.IO.Path]::GetFileName($Filename) -ne $Filename)
    ) {
        throw "Refusing unsafe release asset filename: $Filename"
    }
}

function Find-ExpectedSha256 {
    param(
        [Parameter(Mandatory = $true)][string]$SumsText,
        [Parameter(Mandatory = $true)][string]$Filename
    )

    $exactMatch = $null
    $basenameMatches = New-Object System.Collections.Generic.List[string]
    $pattern = '^\s*([0-9a-fA-F]{64})\s+\*?(.+?)\s*$'

    foreach ($rawLine in ($SumsText -split "`r?`n")) {
        $trimmed = $rawLine.Trim()
        if ([string]::IsNullOrWhiteSpace($trimmed) -or $trimmed.StartsWith("#")) {
            continue
        }
        if ($rawLine -match $pattern) {
            $digest = $Matches[1].ToLowerInvariant()
            $entryName = $Matches[2].Trim()
            if ($entryName -eq $Filename) {
                $exactMatch = $digest
                break
            }
            $normalized = $entryName.Replace("\", "/")
            $parts = $normalized.Split("/")
            if ($parts[$parts.Length - 1] -eq $Filename) {
                $basenameMatches.Add($digest)
            }
        }
    }

    if ($exactMatch) {
        return $exactMatch
    }
    if ($basenameMatches.Count -eq 1) {
        return $basenameMatches[0]
    }
    return $null
}

function Format-ProgressBar {
    param(
        [Parameter(Mandatory = $true)][int]$Percent,
        [int]$Width = 24,
        [string]$Label = ""
    )

    $pct = [Math]::Max(0, [Math]::Min(100, $Percent))
    $filled = [int][Math]::Round(($pct / 100.0) * $Width)
    $bar = ("#" * $filled) + ("-" * ($Width - $filled))
    $pctText = $pct.ToString().PadLeft(3, " ")
    if ([string]::IsNullOrEmpty($Label)) {
        return "[$bar] $pctText%"
    }
    return "${Label}: [$bar] $pctText%"
}

function Invoke-WebDownload {
    param(
        [Parameter(Mandatory = $true)][string]$Uri,
        [Parameter(Mandatory = $true)][string]$OutFile,
        [switch]$ShowProgress,
        [string]$Label = ""
    )

    if (-not $ShowProgress) {
        $headers = Get-DownloadHeaders
        $webParams = @{
            Uri     = $Uri
            OutFile = $OutFile
            Headers = $headers
        }
        if ($PSVersionTable.PSVersion.Major -lt 6) {
            $webParams["UseBasicParsing"] = $true
        }
        Invoke-WebRequest @webParams | Out-Null
        return
    }

    $request = [System.Net.HttpWebRequest]::Create($Uri)
    $request.UserAgent = $UserAgent
    $request.AllowAutoRedirect = $true

    $response = $null
    $respStream = $null
    $fileStream = $null
    $isRedirected = $false
    try {
        $isRedirected = [Console]::IsOutputRedirected
    } catch {
        $isRedirected = $false
    }

    try {
        $response = $request.GetResponse()
        $totalBytes = [long]$response.ContentLength
        $respStream = $response.GetResponseStream()
        $fileStream = [System.IO.File]::Create($OutFile)
        $buffer = New-Object byte[] 16384
        $downloaded = [long]0
        $lastPct = -1

        $startLine = Format-ProgressBar -Percent 0 -Label $Label
        if ($isRedirected) {
            Write-Output $startLine
        } else {
            [Console]::Write("`r$startLine")
        }
        $lastPct = 0

        while (($read = $respStream.Read($buffer, 0, $buffer.Length)) -gt 0) {
            $fileStream.Write($buffer, 0, $read)
            $downloaded += $read
            if ($totalBytes -gt 0) {
                $pct = [int][Math]::Min(100, [Math]::Floor(($downloaded * 100.0) / $totalBytes))
                if ($pct -ne $lastPct -and $pct -lt 100) {
                    $lastPct = $pct
                    if (-not $isRedirected) {
                        [Console]::Write("`r$(Format-ProgressBar -Percent $pct -Label $Label)")
                    }
                }
            }
        }

        $doneLine = Format-ProgressBar -Percent 100 -Label $Label
        if ($isRedirected) {
            Write-Output $doneLine
        } else {
            [Console]::WriteLine("`r$doneLine")
        }
    } catch {
        if ($fileStream) {
            $fileStream.Dispose()
            $fileStream = $null
        }
        if (Test-Path -LiteralPath $OutFile) {
            Remove-Item -LiteralPath $OutFile -Force -ErrorAction SilentlyContinue
        }
        throw
    } finally {
        if ($fileStream) { $fileStream.Dispose() }
        if ($respStream) { $respStream.Dispose() }
        if ($response) { $response.Close() }
    }
}

function Invoke-UvToolInstall {
    param(
        [Parameter(Mandatory = $true)][string]$UvCommand,
        [Parameter(Mandatory = $true)][string]$Target
    )

    & $UvCommand tool install --force $Target
    if ($LASTEXITCODE -ne 0) {
        throw "uv tool install failed with exit code $LASTEXITCODE."
    }
}

if ($Help) {
    Show-Usage
    return
}

if ($Canary -and -not [string]::IsNullOrWhiteSpace($Version)) {
    throw "Options -Canary and -Version cannot be used together."
}

if (-not [string]::IsNullOrWhiteSpace($Version)) {
    if ($Version.Trim() -notmatch '^[A-Za-z0-9._+-]+$') {
        throw "Invalid release tag: $Version"
    }
}

if ($DryRun) {
    $existingUv = Find-UvCommand
    Show-Disclaimer
    Write-Output ""
    Write-Output "Dry run enabled. No files will be downloaded or installed."
    if (Test-DisclaimerPreAccepted) {
        Write-Output "Step 0: Disclaimer pre-accepted via -Yes / MUSED_ACCEPT_DISCLAIMER"
    } else {
        Write-Output "Step 0: Prompt user to accept the disclaimer before installing"
    }
    if ($existingUv) {
        Write-Output "Step 1: Use existing uv at $existingUv"
    } else {
        Write-Output "Step 1: Install uv from $UvInstallUrl"
    }
    if ($Canary) {
        Write-Output "Step 2: Install canary build via:"
        Write-Output "  uv tool install --force $CanarySpec"
        return
    }
    if (-not [string]::IsNullOrWhiteSpace($Version)) {
        $plannedApi = "$GitHubApiBase/releases/tags/$($Version.Trim())"
    } else {
        $plannedApi = "$GitHubApiBase/releases/latest"
    }
    Write-Output "Step 2: Fetch release metadata from $plannedApi"
    Write-Output "Step 3: Download release .whl and SHA256SUMS.txt to a temporary directory"
    Write-Output "Step 4: Verify wheel SHA256 checksum against SHA256SUMS.txt using Get-FileHash"
    Write-Output "Step 5: Run: uv tool install --force <downloaded-wheel.whl>"
    return
}

Confirm-Disclaimer

$uvExe = Ensure-Uv

if ($Canary) {
    Write-Output "Installing mused canary from $CanarySpec..."
    Invoke-UvToolInstall -UvCommand $uvExe -Target $CanarySpec
    Add-UvSearchPaths
    Write-Output "mused installation complete."
    if (-not (Get-Command mused -ErrorAction SilentlyContinue)) {
        Write-Output "Note: mused is not yet on your current PATH. Restart your terminal or run 'uv tool update-shell'."
    }
    return
}

$release = Invoke-GitHubReleaseQuery -Tag $Version
$assets = Resolve-ReleaseAssets -ReleasePayload $release

if (-not $assets.WheelName -or -not $assets.WheelUrl -or -not $assets.ChecksumsUrl) {
    $tagProp = $release.PSObject.Properties["tag_name"]
    $tagLabel = if ($tagProp -and $tagProp.Value) { [string]$tagProp.Value } else { $Version }
    throw "Release $tagLabel is missing a wheel (.whl) or SHA256SUMS.txt asset; refusing unverified installation."
}

Assert-SafeAssetFilename -Filename $assets.WheelName

$tempDir = Join-Path ([System.IO.Path]::GetTempPath()) ("mused-install-" + [System.Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $tempDir -Force | Out-Null

try {
    $sumsPath = Join-Path $tempDir "SHA256SUMS.txt"
    $wheelPath = Join-Path $tempDir $assets.WheelName

    Write-Output "Downloading SHA256SUMS.txt..."
    Invoke-WebDownload -Uri $assets.ChecksumsUrl -OutFile $sumsPath

    Write-Output "Downloading $($assets.WheelName)..."
    Invoke-WebDownload -Uri $assets.WheelUrl -OutFile $wheelPath -ShowProgress -Label "Downloading $($assets.WheelName)"

    $sumsText = Get-Content -LiteralPath $sumsPath -Raw -Encoding UTF8
    if ([string]::IsNullOrWhiteSpace($sumsText)) {
        Remove-Item -LiteralPath $wheelPath -Force -ErrorAction SilentlyContinue
        throw "SHA256SUMS.txt is empty; aborting installation."
    }
    $expectedSha = Find-ExpectedSha256 -SumsText $sumsText -Filename $assets.WheelName
    if (-not $expectedSha) {
        Remove-Item -LiteralPath $wheelPath -Force -ErrorAction SilentlyContinue
        throw "Checksum entry for '$($assets.WheelName)' was not found in SHA256SUMS.txt. Aborting installation."
    }

    $actualSha = (Get-FileHash -LiteralPath $wheelPath -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($actualSha -ne $expectedSha) {
        Remove-Item -LiteralPath $wheelPath -Force -ErrorAction SilentlyContinue
        throw "SHA256 mismatch for $($assets.WheelName): expected $expectedSha, got $actualSha. Deleted downloaded wheel and aborted."
    }

    Write-Output "Verified SHA256 for $($assets.WheelName): $actualSha"
    Write-Output "Installing $($assets.WheelName) with uv..."
    Invoke-UvToolInstall -UvCommand $uvExe -Target $wheelPath
} finally {
    if (Test-Path -LiteralPath $tempDir) {
        Remove-Item -LiteralPath $tempDir -Recurse -Force -ErrorAction SilentlyContinue
    }
}

Add-UvSearchPaths
Write-Output "mused installation complete."
if (-not (Get-Command mused -ErrorAction SilentlyContinue)) {
    Write-Output "Note: mused is not yet on your current PATH. Restart your terminal or run 'uv tool update-shell'."
}
