# Cross-platform Windows PowerShell installer for mused (PowerShell 5.1 & 7+).
# Installs the native prebuilt mused.exe binary with SHA-256 verification.
# Usage:
#   irm https://raw.githubusercontent.com/yodeput/mused/main/install.ps1 | iex
#   .\install.ps1 -Canary
#   .\install.ps1 -Version v0.2.0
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
$TargetTriple = "x86_64-pc-windows-msvc"
$DefaultGitHubApiUrl = "https://api.github.com"
$DefaultReleasesBaseUrl = "https://github.com/$Repo/releases/download"
$UserAgent = "mused-installer"

function Get-GitHubApiBase {
    $raw = if (-not [string]::IsNullOrWhiteSpace($env:MUSED_GITHUB_API_URL)) {
        $env:MUSED_GITHUB_API_URL.TrimEnd("/")
    } else {
        $DefaultGitHubApiUrl
    }
    return "$raw/repos/$Repo"
}

function Resolve-DownloadUrl {
    param([Parameter(Mandatory = $true)][string]$Url)

    if (-not [string]::IsNullOrWhiteSpace($env:MUSED_RELEASES_BASE_URL)) {
        $override = $env:MUSED_RELEASES_BASE_URL.TrimEnd("/")
        if ($Url.StartsWith("$DefaultReleasesBaseUrl/")) {
            $suffix = $Url.Substring($DefaultReleasesBaseUrl.Length)
            return "$override$suffix"
        }
    }
    return $Url
}

function Resolve-InstallDir {
    if (-not [string]::IsNullOrWhiteSpace($env:MUSED_INSTALL_DIR)) {
        return $env:MUSED_INSTALL_DIR.TrimEnd("\", "/")
    }
    if (-not [string]::IsNullOrWhiteSpace($env:LOCALAPPDATA)) {
        return (Join-Path $env:LOCALAPPDATA "mused\bin")
    }
    if (-not [string]::IsNullOrWhiteSpace($env:USERPROFILE)) {
        return (Join-Path $env:USERPROFILE ".local\bin")
    }
    throw "Could not determine installation directory. Set MUSED_INSTALL_DIR or LOCALAPPDATA."
}

function Show-Usage {
    Write-Output @"
mused installer (Windows PowerShell native binary)

Usage:
  install.ps1 [-Canary] [-Version <tag>] [-DryRun] [-Yes] [-Help]

Options:
  -Canary            Install latest canary pre-release build
  -Version <tag>     Install a specific GitHub Release tag (for example: v0.2.0)
  -DryRun            Print planned installation steps without modifying the system
  -Yes, -y           Accept the unofficial Meta AI / Muse disclaimer without prompting
  -Help, -h          Show this help message and exit

Environment variables:
  GITHUB_TOKEN            Optional GitHub token sent only to GitHub API requests
  MUSED_ACCEPT_DISCLAIMER Set to 1 to accept the disclaimer non-interactively
  MUSED_INSTALL_DIR       Override installation directory (default: %LOCALAPPDATA%\mused\bin)
  MUSED_GITHUB_API_URL    Override GitHub API base URL (default: $DefaultGitHubApiUrl)
  MUSED_RELEASES_BASE_URL Override release asset base URL (default: $DefaultReleasesBaseUrl)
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
    param(
        [string]$Tag,
        [switch]$IsCanary
    )

    $apiBase = Get-GitHubApiBase
    $headers = Get-GitHubApiHeaders

    if ($IsCanary) {
        $url = "$apiBase/releases/tags/canary"
        Write-Output "Fetching GitHub canary release metadata for $Repo..."
        try {
            return Invoke-RestMethod -Uri $url -Headers $headers
        } catch {
            $status = Get-HttpStatusCode -ErrorRecord $_
            if ($status -eq 403 -or $status -eq 429) {
                throw "GitHub API request failed with HTTP $status for $url. Set GITHUB_TOKEN and retry."
            }
            if ($status -eq 404) {
                throw "GitHub canary release not found (HTTP 404): $url"
            }
            throw "GitHub API request failed for ${url}: $($_.Exception.Message)"
        }
    }

    if ([string]::IsNullOrWhiteSpace($Tag)) {
        $url = "$apiBase/releases/latest"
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
    $url = "$apiBase/releases/tags/$encodedTag"
    Write-Output "Fetching GitHub Release metadata for tag $trimmedTag..."
    try {
        return Invoke-RestMethod -Uri $url -Headers $headers
    } catch {
        $status = Get-HttpStatusCode -ErrorRecord $_
        if ($status -eq 404 -and -not ($trimmedTag.StartsWith("v") -or $trimmedTag.StartsWith("V"))) {
            $altTag = "v$trimmedTag"
            $altUrl = "$apiBase/releases/tags/$([System.Uri]::EscapeDataString($altTag))"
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

    $tagProp = $ReleasePayload.PSObject.Properties["tag_name"]
    $tagName = if ($tagProp -and $null -ne $tagProp.Value) { ([string]$tagProp.Value).Trim() } else { "" }
    $cleanVer = $tagName.TrimStart("v", "V")
    $expectedAsset = "mused-$cleanVer-$TargetTriple.zip"

    $assetName = $null
    $assetUrl = $null
    $fallbackName = $null
    $fallbackUrl = $null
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
        $downloadUrl = Resolve-DownloadUrl -Url $downloadUrl
        if ($name -eq "SHA256SUMS.txt") {
            $checksumsUrl = $downloadUrl
        } elseif ($name -eq $expectedAsset) {
            $assetName = $name
            $assetUrl = $downloadUrl
        } elseif ($name.EndsWith("-$TargetTriple.zip") -and -not $fallbackName) {
            $fallbackName = $name
            $fallbackUrl = $downloadUrl
        }
    }

    if (-not $assetName -and $fallbackName) {
        $assetName = $fallbackName
        $assetUrl = $fallbackUrl
    }

    return @{
        TagName      = $tagName
        AssetName    = $assetName
        AssetUrl     = $assetUrl
        ChecksumsUrl = $checksumsUrl
    }
}

function Assert-SafeAssetFilename {
    param([Parameter(Mandatory = $true)][string]$Filename)

    if (
        [string]::IsNullOrWhiteSpace($Filename) -or
        $Filename -eq "." -or
        $Filename -eq ".." -or
        $Filename.Contains("..") -or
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

# Download public release assets without GITHUB_TOKEN.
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

function Expand-VerifiedMusedZip {
    param(
        [Parameter(Mandatory = $true)][string]$ZipPath,
        [Parameter(Mandatory = $true)][string]$ExtractDir
    )

    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $fullExtractRoot = [System.IO.Path]::GetFullPath($ExtractDir)
    if (-not $fullExtractRoot.EndsWith([System.IO.Path]::DirectorySeparatorChar)) {
        $fullExtractRoot += [System.IO.Path]::DirectorySeparatorChar
    }

    $archive = [System.IO.Compression.ZipFile]::OpenRead($ZipPath)
    $foundBinary = $null
    try {
        foreach ($entry in $archive.Entries) {
            $entryName = $entry.FullName
            if (
                $entryName.StartsWith("/") -or
                $entryName.StartsWith("\") -or
                $entryName.Contains(":") -or
                $entryName -match '(^|[\\/])\.\.([\\/]|$)'
            ) {
                throw "Refusing zip archive with unsafe entry path: $entryName"
            }

            $destPath = [System.IO.Path]::GetFullPath((Join-Path $ExtractDir $entryName))
            if (-not $destPath.StartsWith($fullExtractRoot, [System.StringComparison]::OrdinalIgnoreCase)) {
                throw "Refusing zip-slip entry path: $entryName"
            }

            if ($entryName.EndsWith("/") -or $entryName.EndsWith("\")) {
                continue
            }

            $leafName = [System.IO.Path]::GetFileName($entryName)
            if ($leafName -ieq "mused.exe") {
                $parentDir = [System.IO.Path]::GetDirectoryName($destPath)
                if (-not (Test-Path -LiteralPath $parentDir)) {
                    New-Item -ItemType Directory -Path $parentDir -Force | Out-Null
                }
                [System.IO.Compression.ZipFileExtensions]::ExtractToFile($entry, $destPath, $true)
                $foundBinary = $destPath
            }
        }
    } finally {
        $archive.Dispose()
    }

    if (-not $foundBinary -or -not (Test-Path -LiteralPath $foundBinary)) {
        throw "Archive did not contain mused.exe."
    }
    return $foundBinary
}

function Remove-LegacyUvMused {
    $uvCmd = Get-Command uv -ErrorAction SilentlyContinue
    if (-not $uvCmd) {
        return
    }
    try {
        $toolList = & $uvCmd.Source tool list 2>$null
        if ($toolList -and (($toolList -join "`n") -match '(?m)^mused(\s|$)')) {
            Write-Output "Removing legacy uv-managed mused installation..."
            & $uvCmd.Source tool uninstall mused *> $null
        }
    } catch {
        # Best-effort cleanup only; ignore errors if shim is in use.
    }
}

function Add-DirToUserPath {
    param([Parameter(Mandatory = $true)][string]$Directory)

    $currentEntries = @()
    if (-not [string]::IsNullOrEmpty($env:Path)) {
        $currentEntries = @($env:Path -split ";" | Where-Object { $_ -ne "" })
    }
    if ($currentEntries -notcontains $Directory) {
        $env:Path = if ([string]::IsNullOrEmpty($env:Path)) { $Directory } else { "$Directory;$env:Path" }
    }

    try {
        $userPath = [Environment]::GetEnvironmentVariable("Path", "User")
        $userEntries = @()
        if (-not [string]::IsNullOrEmpty($userPath)) {
            $userEntries = @($userPath -split ";" | Where-Object { $_ -ne "" })
        }
        $alreadyPresent = $false
        foreach ($entry in $userEntries) {
            if ($entry.TrimEnd("\").Equals($Directory.TrimEnd("\"), [System.StringComparison]::OrdinalIgnoreCase)) {
                $alreadyPresent = $true
                break
            }
        }
        if (-not $alreadyPresent) {
            $newUserPath = if ([string]::IsNullOrEmpty($userPath)) { $Directory } else { "$Directory;$userPath" }
            [Environment]::SetEnvironmentVariable("Path", $newUserPath, "User")
            Write-Output "Added $Directory to your User PATH."
        }
    } catch {
        Write-Output "Note: Could not persist $Directory to User PATH automatically. Add it manually."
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

$installDir = Resolve-InstallDir
$installBin = Join-Path $installDir "mused.exe"

if ($DryRun) {
    $apiBase = Get-GitHubApiBase
    Show-Disclaimer
    Write-Output ""
    Write-Output "Dry run enabled. No files will be downloaded or installed."
    if (Test-DisclaimerPreAccepted) {
        Write-Output "Step 0: Disclaimer pre-accepted via -Yes / MUSED_ACCEPT_DISCLAIMER"
    } else {
        Write-Output "Step 0: Prompt user to accept the disclaimer before installing"
    }
    Write-Output "Step 1: Target triple: $TargetTriple"
    Write-Output "Step 2: Target installation path: $installBin"
    if ($Canary) {
        $plannedApi = "$apiBase/releases/tags/canary"
    } elseif (-not [string]::IsNullOrWhiteSpace($Version)) {
        $plannedApi = "$apiBase/releases/tags/$($Version.Trim())"
    } else {
        $plannedApi = "$apiBase/releases/latest"
    }
    Write-Output "Step 3: Fetch release metadata from $plannedApi"
    Write-Output "Step 4: Download mused-<ver>-$TargetTriple.zip and SHA256SUMS.txt to a temporary directory"
    Write-Output "Step 5: Verify archive SHA256 checksum against SHA256SUMS.txt using Get-FileHash"
    Write-Output "Step 6: Validate zip entries against zip-slip and atomically install mused.exe to $installBin"
    Write-Output "Step 7: Ensure $installDir is on your User PATH"
    return
}

Confirm-Disclaimer

$release = Invoke-GitHubReleaseQuery -Tag $Version -IsCanary:$Canary
$assets = Resolve-ReleaseAssets -ReleasePayload $release

if (-not $assets.AssetName -or -not $assets.AssetUrl -or -not $assets.ChecksumsUrl) {
    $tagLabel = if ($assets.TagName) { $assets.TagName } else { $Version }
    throw "Release $tagLabel is missing archive for $TargetTriple or SHA256SUMS.txt; refusing unverified installation."
}

Assert-SafeAssetFilename -Filename $assets.AssetName

$tempDir = Join-Path ([System.IO.Path]::GetTempPath()) ("mused-install-" + [System.Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $tempDir -Force | Out-Null

try {
    $sumsPath = Join-Path $tempDir "SHA256SUMS.txt"
    $zipPath = Join-Path $tempDir $assets.AssetName
    $extractDir = Join-Path $tempDir "extract"
    New-Item -ItemType Directory -Path $extractDir -Force | Out-Null

    Write-Output "Downloading SHA256SUMS.txt..."
    Invoke-WebDownload -Uri $assets.ChecksumsUrl -OutFile $sumsPath

    Write-Output "Downloading $($assets.AssetName)..."
    Invoke-WebDownload -Uri $assets.AssetUrl -OutFile $zipPath -ShowProgress -Label "Downloading $($assets.AssetName)"

    $sumsText = Get-Content -LiteralPath $sumsPath -Raw -Encoding UTF8
    if ([string]::IsNullOrWhiteSpace($sumsText)) {
        Remove-Item -LiteralPath $zipPath -Force -ErrorAction SilentlyContinue
        throw "SHA256SUMS.txt is empty; aborting installation."
    }
    $expectedSha = Find-ExpectedSha256 -SumsText $sumsText -Filename $assets.AssetName
    if (-not $expectedSha) {
        Remove-Item -LiteralPath $zipPath -Force -ErrorAction SilentlyContinue
        throw "Checksum entry for '$($assets.AssetName)' was not found in SHA256SUMS.txt. Aborting installation."
    }

    $actualSha = (Get-FileHash -LiteralPath $zipPath -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($actualSha -ne $expectedSha) {
        Remove-Item -LiteralPath $zipPath -Force -ErrorAction SilentlyContinue
        throw "SHA256 mismatch for $($assets.AssetName): expected $expectedSha, got $actualSha. Deleted downloaded archive and aborted."
    }

    Write-Output "Verified SHA256 for $($assets.AssetName): $actualSha"
    Remove-LegacyUvMused
    $extractedExe = Expand-VerifiedMusedZip -ZipPath $zipPath -ExtractDir $extractDir

    if (-not (Test-Path -LiteralPath $installDir)) {
        New-Item -ItemType Directory -Path $installDir -Force | Out-Null
    }
    $stagedExe = Join-Path $installDir (".mused.exe.tmp." + [System.Guid]::NewGuid().ToString("N"))
    Copy-Item -LiteralPath $extractedExe -Destination $stagedExe -Force
    try {
        Move-Item -LiteralPath $stagedExe -Destination $installBin -Force
    } catch {
        Remove-Item -LiteralPath $stagedExe -Force -ErrorAction SilentlyContinue
        throw
    }
} finally {
    if (Test-Path -LiteralPath $tempDir) {
        Remove-Item -LiteralPath $tempDir -Recurse -Force -ErrorAction SilentlyContinue
    }
}

Add-DirToUserPath -Directory $installDir
Write-Output "mused installation complete: $installBin"
Write-Output "Open a new terminal if 'mused' is not immediately recognized."
