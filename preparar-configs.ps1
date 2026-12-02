param(
    [Parameter(Mandatory)]
    [ValidateSet(2, 3)]
    [int]$Integrantes
)

$ErrorActionPreference = 'Stop'
Push-Location -LiteralPath $PSScriptRoot
try {
    if (-not (Test-Path -LiteralPath '.env' -PathType Leaf)) {
        throw 'Crea primero el fichero .env con las IP del cable.'
    }

    $equipos = [ordered]@{
        A = @('kafka1', 'nodered', 'productor', 'consumidor1')
        B = @('kafka2', 'consumidor2')
    }
    if ($Integrantes -eq 2) {
        $equipos.A += @('kafka3', 'consumidor3')
    } else {
        $equipos['C'] = @('kafka3', 'consumidor3')
    }

    foreach ($equipo in $equipos.Keys) {
        $servicios = $equipos[$equipo]
        $configuracion = docker compose --env-file .env config --no-path-resolution --no-env-resolution @servicios
        if ($LASTEXITCODE -ne 0) {
            throw "Docker Compose no pudo generar la configuracion para el portatil $equipo."
        }

        $directorio = Join-Path (Join-Path $PSScriptRoot 'portatiles') $equipo
        New-Item -ItemType Directory -Force -Path $directorio | Out-Null
        $destino = Join-Path $directorio 'docker-compose.yml'
        [System.IO.File]::WriteAllLines($destino, [string[]]$configuracion)
        Write-Output $destino
    }
} finally {
    Pop-Location
}
