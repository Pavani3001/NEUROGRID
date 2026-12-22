# Read-only verification helper for Milestone 1
$ErrorActionPreference = "Stop"

Write-Host "Running backend tests..."
& "$PSScriptRoot\..\backend\.venv\Scripts\python.exe" -m pytest "$PSScriptRoot\..\backend\tests" -v

Write-Host "Running frontend TypeScript check..."
Push-Location "$PSScriptRoot\..\frontend"
try {
    npm run typecheck
} finally {
    Pop-Location
}
