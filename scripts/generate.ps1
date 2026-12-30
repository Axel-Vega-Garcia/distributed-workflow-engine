# Regenerate the checked-in v1 bindings on Windows x64.
$ErrorActionPreference = 'Stop'
$tools = Join-Path $env:TEMP 'dwe-protoc-33.5'
$oldBin = $env:GOBIN
Push-Location (Join-Path $PSScriptRoot '..')
try {
    $env:GOBIN = Join-Path $tools 'bin'
    New-Item -ItemType Directory -Force -Path $env:GOBIN | Out-Null
    $zip = Join-Path $tools 'protoc.zip'
    $url = 'https://github.com/protocolbuffers/protobuf/releases/download/v33.5/protoc-33.5-win64.zip'
    if (-not (Test-Path -LiteralPath $zip)) {
        Invoke-WebRequest -UseBasicParsing -Uri $url -OutFile $zip
    }
    if ((Get-FileHash -LiteralPath $zip -Algorithm SHA256).Hash -ne '7E3468CD1FBD1AE9361A5304D4AC28FBD593AA1A425B5464BD9D4DA5FCA224B4') {
        throw "Unexpected protoc checksum at $zip"
    }
    Expand-Archive -LiteralPath $zip -DestinationPath $tools -Force
    go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.11
    if ($LASTEXITCODE) { throw 'protoc-gen-go installation failed' }
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.1
    if ($LASTEXITCODE) { throw 'protoc-gen-go-grpc installation failed' }
    & "$env:GOBIN\protoc.exe" `
        "--plugin=protoc-gen-go=$env:GOBIN\protoc-gen-go.exe" `
        "--plugin=protoc-gen-go-grpc=$env:GOBIN\protoc-gen-go-grpc.exe" `
        --go_out=. --go_opt=paths=source_relative `
        --go-grpc_out=. --go-grpc_opt=paths=source_relative `
        api/worker/v1/worker.proto
    if ($LASTEXITCODE) { throw 'Protocol Buffers generation failed' }
} finally {
    Pop-Location
    $env:GOBIN = $oldBin
}
