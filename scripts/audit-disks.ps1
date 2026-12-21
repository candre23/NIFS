<#
.SYNOPSIS
    Audits all disks mounted under a specified directory (default: C:\array) on Windows.
.DESCRIPTION
    Queries Win32_Volume for all mounted volumes under C:\array (including nested mount points),
    detects whether each volume holds DrivePool data (PoolPart.*) and/or SnapRAID parity files,
    and prints a Markdown-formatted report + saves a copy to disk-audit-report.md.
.EXAMPLE
    .\audit-disks.ps1
    .\audit-disks.ps1 -ArrayRoot "C:\array" -OutFile "C:\temp\audit.md"
#>

[CmdletBinding()]
param(
    [string]$ArrayRoot = "C:\array",
    [string]$OutFile   = "disk-audit-report.md"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

# Normalize root path with trailing backslash
$normalizedRoot = $ArrayRoot.TrimEnd('\') + '\'

if (-not (Test-Path -LiteralPath $normalizedRoot)) {
    Write-Error "Directory not found: $normalizedRoot"
    exit 1
}

Write-Host "Scanning mounted volumes under $normalizedRoot ..." -ForegroundColor Cyan

# Win32_Volume natively enumerates directory mount points without requiring elevation
$volumes = Get-CimInstance -ClassName Win32_Volume |
    Where-Object {
        $_.Name -and
        $_.Name.StartsWith($normalizedRoot, [System.StringComparison]::OrdinalIgnoreCase) -and
        $_.Name.Length -gt $normalizedRoot.Length
    } |
    Sort-Object -Property Name

if (-not $volumes) {
    Write-Warning "No mounted volumes found under $normalizedRoot."
    exit 0
}

$TiB = [double]1TB  # 1024^4 bytes (matches Windows Explorer / DrivePool 'TB' display)
$rows = [System.Collections.Generic.List[object]]::new()

foreach ($vol in $volumes) {
    $mountRel = $vol.Name.Substring($normalizedRoot.Length).TrimEnd('\')
    $capBytes  = if ($null -ne $vol.Capacity)  { [double]$vol.Capacity }  else { 0.0 }
    $freeBytes = if ($null -ne $vol.FreeSpace) { [double]$vol.FreeSpace } else { 0.0 }
    $usedBytes = [Math]::Max(0.0, $capBytes - $freeBytes)

    $capTiB  = $capBytes  / $TiB
    $usedTiB = $usedBytes / $TiB
    $freeTiB = $freeBytes / $TiB
    $usedPct = if ($capBytes -gt 0) { ($usedBytes / $capBytes) * 100.0 } else { 0.0 }

    # Lightweight top-level inspection (no recursion) to classify Data vs Parity
    $hasPoolPart = $false
    $hasParity   = $false
    try {
        $topItems = Get-ChildItem -LiteralPath $vol.Name -Force -ErrorAction SilentlyContinue
        foreach ($item in $topItems) {
            if ($item.PSIsContainer -and $item.Name -like "PoolPart.*") {
                $hasPoolPart = $true
            }
            elseif (-not $item.PSIsContainer -and $item.Name -like "*parity*") {
                $hasParity = $true
            }
        }
    }
    catch {
        # Ignore access errors on locked/unreadable roots
    }

    $role = if ($hasPoolPart -and $hasParity) { "Data+Parity" }
            elseif ($hasPoolPart)             { "Data" }
            elseif ($hasParity)               { "Parity" }
            else                              { "Other" }

    $rows.Add([PSCustomObject]@{
        Mount     = $mountRel
        Label     = if ($vol.Label) { $vol.Label } else { "-" }
        Role      = $role
        FS        = if ($vol.FileSystem) { $vol.FileSystem } else { "-" }
        SizeTiB   = $capTiB
        UsedTiB   = $usedTiB
        FreeTiB   = $freeTiB
        UsedPct   = $usedPct
        SizeBytes = $capBytes
        UsedBytes = $usedBytes
        FreeBytes = $freeBytes
    })
}

# Build Markdown report
$sb = [System.Text.StringBuilder]::new()
[void]$sb.AppendLine(('### Disk Audit Report (`{0}`)' -f $normalizedRoot))
[void]$sb.AppendLine("_All sizes in binary TiB (same units Windows Explorer & DrivePool display as TB)._")
[void]$sb.AppendLine()
[void]$sb.AppendLine("| Mount | Label | Role | FS | Size (TiB) | Used (TiB) | Free (TiB) | Used % |")
[void]$sb.AppendLine("| :--- | :--- | :--- | :--- | ---: | ---: | ---: | ---: |")

foreach ($r in $rows) {
    [void]$sb.AppendLine(
        ("| {0} | {1} | {2} | {3} | {4:N2} | {5:N2} | {6:N2} | {7:N1}% |" -f
            $r.Mount, $r.Label, $r.Role, $r.FS,
            $r.SizeTiB, $r.UsedTiB, $r.FreeTiB, $r.UsedPct)
    )
}

# Summary section by Role
[void]$sb.AppendLine()
[void]$sb.AppendLine("### Summary by Role")
[void]$sb.AppendLine()
[void]$sb.AppendLine("| Role | Disks | Total Size (TiB) | Total Used (TiB) | Total Free (TiB) | Avg Used % |")
[void]$sb.AppendLine("| :--- | ---: | ---: | ---: | ---: | ---: |")

$groups = $rows | Group-Object -Property Role | Sort-Object -Property Name
foreach ($g in $groups) {
    $gSize = ($g.Group | Measure-Object -Property SizeBytes -Sum).Sum
    $gUsed = ($g.Group | Measure-Object -Property UsedBytes -Sum).Sum
    $gFree = ($g.Group | Measure-Object -Property FreeBytes -Sum).Sum
    $gPct  = if ($gSize -gt 0) { ($gUsed / $gSize) * 100.0 } else { 0.0 }
    [void]$sb.AppendLine(
        ("| {0} | {1} | {2:N2} | {3:N2} | {4:N2} | {5:N1}% |" -f
            $g.Name, $g.Count, ($gSize / $TiB), ($gUsed / $TiB), ($gFree / $TiB), $gPct)
    )
}

$allSize = ($rows | Measure-Object -Property SizeBytes -Sum).Sum
$allUsed = ($rows | Measure-Object -Property UsedBytes -Sum).Sum
$allFree = ($rows | Measure-Object -Property FreeBytes -Sum).Sum
$allPct  = if ($allSize -gt 0) { ($allUsed / $allSize) * 100.0 } else { 0.0 }
[void]$sb.AppendLine(
    ("| **Total** | **{0}** | **{1:N2}** | **{2:N2}** | **{3:N2}** | **{4:N1}%** |" -f
        $rows.Count, ($allSize / $TiB), ($allUsed / $TiB), ($allFree / $TiB), $allPct)
)

$report = $sb.ToString()

# Output to console and save to file
Write-Output $report
Set-Content -Path $OutFile -Value $report -Encoding UTF8
Write-Host "`nReport saved to: $(Resolve-Path $OutFile)" -ForegroundColor Green
