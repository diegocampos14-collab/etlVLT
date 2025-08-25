$ErrorActionPreference = 'Stop'

# 1) Crear carpetas base
New-Item -ItemType Directory -Path 'C:\Hadoop\bin' -Force | Out-Null
New-Item -ItemType Directory -Path 'C:\tmp' -Force | Out-Null

# 2) Definir versiones a probar (Hadoop 3.3.x)
$versions = @('3.3.2','3.3.6','3.3.4','3.3.1')

function Get-FromUrls([string[]] $urls, [string] $outPath) {
  foreach ($u in $urls) {
    try {
      Invoke-WebRequest -Uri $u -OutFile $outPath -UseBasicParsing -TimeoutSec 90
    } catch {
      try { & curl.exe -L -o $outPath $u } catch {}
    }
    if (Test-Path $outPath) { return $true }
  }
  return $false
}

$winutils = 'C:\Hadoop\bin\winutils.exe'
$hadoopDll = 'C:\Hadoop\bin\hadoop.dll'
$ok = $false

foreach ($ver in $versions) {
  # 3) Descargar binarios para la versión
  $exeUrls = @(
    "https://github.com/cdarlint/winutils/raw/master/hadoop-$ver/bin/winutils.exe",
    "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-$ver/bin/winutils.exe",
    "https://github.com/kontext-tech/winutils/raw/master/hadoop-$ver/bin/winutils.exe"
  )
  $dllUrls = @(
    "https://github.com/cdarlint/winutils/raw/master/hadoop-$ver/bin/hadoop.dll",
    "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-$ver/bin/hadoop.dll",
    "https://github.com/kontext-tech/winutils/raw/master/hadoop-$ver/bin/hadoop.dll"
  )

  if (-not (Get-FromUrls $exeUrls $winutils)) { continue }
  Unblock-File $winutils -ErrorAction SilentlyContinue
  $dllOk = Get-FromUrls $dllUrls $hadoopDll
  if ($dllOk) { Unblock-File $hadoopDll -ErrorAction SilentlyContinue }

  # 4) Configurar variables de entorno (Usuario)
  $targetHome = 'C:\Hadoop'
  [Environment]::SetEnvironmentVariable('HADOOP_HOME', $targetHome, 'User')
  $userPath = [Environment]::GetEnvironmentVariable('Path','User')
  if (-not $userPath) { $userPath = '' }
  $parts = $userPath -split ';' | Where-Object { $_ -ne '' } | ForEach-Object { $_.Trim() }
  # Remover variantes y duplicados
  $parts = $parts | Where-Object { $_ -ne 'C:\Hadoop' -and $_ -ne 'C:\Hadoop\bin' -and $_ -ne 'C:\Hadoop\\bin' }
  $parts += 'C:\Hadoop\bin'
  $newPath = ($parts -join ';').Trim(';')
  [Environment]::SetEnvironmentVariable('Path', $newPath, 'User')

  # 5) Variables en esta sesión
  $env:HADOOP_HOME = $targetHome
  if ($env:Path -notlike '*C:\Hadoop\bin*') { $env:Path += ';C:\Hadoop\bin' }

  # 6) Permisos a C:\tmp para el usuario actual
  $grant = "$($env:USERNAME):(OI)(CI)F"
  Start-Process -FilePath 'icacls.exe' -ArgumentList @('C:\tmp','/grant', $grant, '/T') -NoNewWindow -Wait

  # 7) Validación winutils
  Push-Location 'C:\Hadoop\bin'
  try {
    $p = Start-Process -FilePath $winutils -ArgumentList 'ls','.' -NoNewWindow -PassThru -Wait -RedirectStandardError 'stderr.txt' -RedirectStandardOutput 'stdout.txt'
    $exit = $p.ExitCode
    $stderr = (Get-Content 'stderr.txt' -ErrorAction SilentlyContinue | Out-String)
  } finally { Pop-Location }

  if ($exit -eq 0 -and ($stderr -notmatch 'no es compatible' -and $stderr -notmatch 'error=216')) {
    Write-Host "winutils OK con Hadoop $ver y variables de entorno corregidas (Usuario)."
    $ok = $true
    break
  } else {
    Write-Warning "winutils descargado para $ver pero validación falló (exit=$exit). Probando siguiente versión..."
  }
}

if (-not $ok) {
  Write-Warning 'No se encontró una versión de winutils compatible (3.3.6/3.3.4/3.3.1).'
  Write-Warning 'Limpiando HADOOP_HOME de entorno de usuario para evitar bloqueos.'
  [Environment]::SetEnvironmentVariable('HADOOP_HOME', $null, 'User')
  exit 0
}

Write-Host 'Entorno configurado. Cierre y vuelva a abrir la terminal para que PATH/HADOOP_HOME (Usuario) se apliquen a nuevas sesiones.'
Write-Host 'Puede ejecutar ahora: python run_pipeline.py'
