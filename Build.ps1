param(
    [string]$ReleaseDirectory = (Join-Path (Split-Path -Parent $PSScriptRoot) 'yajarvis-plugin-autoanswer-release')
)

$ErrorActionPreference = 'Stop'
$savedPath = $env:Path
$savedFlags = $env:CARGO_ENCODED_RUSTFLAGS
Push-Location -LiteralPath $PSScriptRoot
try {
    $zig = python -c 'import pathlib, ziglang; print(pathlib.Path(ziglang.__file__).parent)'
    if ($LASTEXITCODE -ne 0) { throw 'Install the ziglang package before building.' }
    $env:Path = $zig + ';' + $env:Path
    $cargoCache = if ($env:CARGO_HOME) {
        [System.IO.Path]::GetFullPath($env:CARGO_HOME)
    } else {
        Join-Path $env:USERPROFILE '.cargo'
    }
    $env:CARGO_ENCODED_RUSTFLAGS = @(
        '-C', 'target-feature=+crt-static',
        ('--remap-path-prefix=' + $PSScriptRoot + '=/src'),
        ('--remap-path-prefix=' + $cargoCache + '=/cargo')
    ) -join [char]31
    cargo +1.97.1 zigbuild --release --locked --target aarch64-unknown-linux-musl --target-dir target
    if ($LASTEXITCODE -ne 0) { throw 'ARM64 build failed.' }
    python package.py arm64 target/aarch64-unknown-linux-musl/release/agent-probe $ReleaseDirectory
    if ($LASTEXITCODE -ne 0) { throw 'Packaging failed.' }
    python verify_package.py (Join-Path $ReleaseDirectory 'jarvis-plugin-arm64.zip') arm64
    if ($LASTEXITCODE -ne 0) { throw 'Package verification failed.' }
} finally {
    $env:Path = $savedPath
    $env:CARGO_ENCODED_RUSTFLAGS = $savedFlags
    Pop-Location
}
