$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.Drawing

$source = Join-Path $PSScriptRoot '..\icon\american.png'
$outDir = Join-Path $PSScriptRoot '..\build'
New-Item -ItemType Directory -Force -Path $outDir | Out-Null

$original = [System.Drawing.Image]::FromFile((Resolve-Path $source))
# electron-builder wants a 256x256 PNG named icon.png in the build folder.
$original.Save((Join-Path $outDir 'icon.png'), [System.Drawing.Imaging.ImageFormat]::Png)
$original.Dispose()

$sizes = 16, 24, 32, 48, 64, 128, 256
$frames = @()
foreach ($size in $sizes) {
  $bitmap = New-Object System.Drawing.Bitmap $size, $size
  $graphics = [System.Drawing.Graphics]::FromImage($bitmap)
  $graphics.InterpolationMode = 'HighQualityBicubic'
  $graphics.PixelOffsetMode = 'HighQuality'
  $graphics.SmoothingMode = 'HighQuality'
  $graphics.DrawImage([System.Drawing.Image]::FromFile((Resolve-Path $source)), 0, 0, $size, $size)
  $graphics.Dispose()
  $buffer = New-Object System.IO.MemoryStream
  $bitmap.Save($buffer, [System.Drawing.Imaging.ImageFormat]::Png)
  $frames += , @{ Size = $size; Bytes = $buffer.ToArray() }
  $buffer.Dispose()
  $bitmap.Dispose()
}

# ICO container: 6-byte header, 16-byte directory entry per image, then PNG payloads.
$ico = New-Object System.IO.MemoryStream
$writer = New-Object System.IO.BinaryWriter $ico
$writer.Write([UInt16]0); $writer.Write([UInt16]1); $writer.Write([UInt16]$frames.Count)
$offset = 6 + (16 * $frames.Count)
foreach ($frame in $frames) {
  $dimension = if ($frame.Size -ge 256) { 0 } else { $frame.Size }
  $writer.Write([Byte]$dimension); $writer.Write([Byte]$dimension)
  $writer.Write([Byte]0); $writer.Write([Byte]0)
  $writer.Write([UInt16]1); $writer.Write([UInt16]32)
  $writer.Write([UInt32]$frame.Bytes.Length); $writer.Write([UInt32]$offset)
  $offset += $frame.Bytes.Length
}
foreach ($frame in $frames) { $writer.Write($frame.Bytes) }
$writer.Flush()
[System.IO.File]::WriteAllBytes((Join-Path $outDir 'icon.ico'), $ico.ToArray())
$writer.Dispose(); $ico.Dispose()

Get-ChildItem $outDir | Select-Object Name, Length
