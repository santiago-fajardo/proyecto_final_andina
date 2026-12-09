Add-Type -AssemblyName System.Drawing
$W = 900; $H = 300
$bmp = New-Object System.Drawing.Bitmap $W, $H
$g = [System.Drawing.Graphics]::FromImage($bmp)
$g.SmoothingMode = 'AntiAlias'
$g.TextRenderingHint = 'AntiAliasGridFit'
$g.Clear([System.Drawing.Color]::Transparent)

# Insignia: cuadrado redondeado naranja con picos andinos
$orange = [System.Drawing.Color]::FromArgb(255, 245, 130, 32)
$dark   = [System.Drawing.Color]::FromArgb(255, 160, 70, 10)
$white  = [System.Drawing.Color]::White
$x = 20; $y = 20; $s = 260; $r = 56
$path = New-Object System.Drawing.Drawing2D.GraphicsPath
$path.AddArc($x, $y, $r, $r, 180, 90)
$path.AddArc($x + $s - $r, $y, $r, $r, 270, 90)
$path.AddArc($x + $s - $r, $y + $s - $r, $r, $r, 0, 90)
$path.AddArc($x, $y + $s - $r, $r, $r, 90, 90)
$path.CloseFigure()
$g.FillPath((New-Object System.Drawing.SolidBrush $orange), $path)

# Pico grande (blanco)
$big = [System.Drawing.Point[]]@(
  (New-Object System.Drawing.Point 55, 235),
  (New-Object System.Drawing.Point 150, 75),
  (New-Object System.Drawing.Point 245, 235))
$g.FillPolygon((New-Object System.Drawing.SolidBrush $white), $big)
# Pico pequeno (sombra naranja oscuro) delante
$small = [System.Drawing.Point[]]@(
  (New-Object System.Drawing.Point 40, 235),
  (New-Object System.Drawing.Point 105, 140),
  (New-Object System.Drawing.Point 170, 235))
$g.FillPolygon((New-Object System.Drawing.SolidBrush $dark), $small)
# Nieve del pico pequeno
$snow = [System.Drawing.Point[]]@(
  (New-Object System.Drawing.Point 105, 140),
  (New-Object System.Drawing.Point 124, 168),
  (New-Object System.Drawing.Point 105, 160),
  (New-Object System.Drawing.Point 86, 168))
$g.FillPolygon((New-Object System.Drawing.SolidBrush $white), $snow)

# Texto
$f1 = New-Object System.Drawing.Font('Arial', 92, [System.Drawing.FontStyle]::Bold, [System.Drawing.GraphicsUnit]::Pixel)
$f2 = New-Object System.Drawing.Font('Arial', 34, [System.Drawing.FontStyle]::Bold, [System.Drawing.GraphicsUnit]::Pixel)
$g.DrawString('ANDINA', $f1, (New-Object System.Drawing.SolidBrush $white), 310, 62)
$g.DrawString('S U P E R M E R C A D O S', $f2, (New-Object System.Drawing.SolidBrush $orange), 316, 178)

$out = Join-Path $PSScriptRoot 'logo_andina.png'
$bmp.Save($out, [System.Drawing.Imaging.ImageFormat]::Png)
$g.Dispose(); $bmp.Dispose()
Write-Output $out
