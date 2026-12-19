$ErrorActionPreference = 'Stop'
Push-Location -LiteralPath $PSScriptRoot
try {
    docker compose config --quiet
    if ($LASTEXITCODE -ne 0) { throw 'Compose invalido.' }
    docker compose up -d --build
    if ($LASTEXITCODE -ne 0) { throw 'Nao foi possivel subir o ambiente.' }
    docker compose ps -a
} finally {
    Pop-Location
}
