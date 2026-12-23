# Connect over HTTPS as a user who is not an administrator, given tests/tls-roots.roc
# as a program. Windows lets only administrators open some certificate stores for
# writing, and the runners of GitHub are administrators, so no other test would notice
# that `Trust.System` asks for too much. Needs an administrator, and leaves a user.
param([Parameter(Mandatory)] [string] $Program)
$ErrorActionPreference = 'Stop'

$name = 'roc-standard'
$password = ConvertTo-SecureString "Aa1!$([guid]::NewGuid())" -AsPlainText -Force
New-LocalUser -Name $name -Password $password | Out-Null
Add-LocalGroupMember -SID 'S-1-5-32-545' -Member $name
$credential = [pscredential]::new($name, $password)

# Where that user can read it.
$directory = Join-Path $env:PUBLIC 'roc-standard-user'
New-Item -ItemType Directory -Force $directory | Out-Null
Copy-Item $Program (Join-Path $directory 'program.exe')
Remove-Item Env:SSL_CERT_FILE, Env:SSL_CERT_DIR -ErrorAction SilentlyContinue

function Invoke-AsUser([string] $file, [string[]] $arguments) {
    $output = Join-Path $env:TEMP 'standard-user.txt'
    $errors = Join-Path $env:TEMP 'standard-user-errors.txt'
    $process = Start-Process $file $arguments -Credential $credential -LoadUserProfile -PassThru `
        -WorkingDirectory $directory -RedirectStandardOutput $output -RedirectStandardError $errors
    $null = $process.Handle # Otherwise there is no exit code.
    if (-not $process.WaitForExit(60000)) { $process.Kill(); throw "$file did not end" }
    $process.WaitForExit()
    $text = (Get-Content -Raw $output) + (Get-Content -Raw $errors)
    Write-Host "--- $file $arguments (exit code $($process.ExitCode))`n$text"
    if ($process.ExitCode -ne 0) { throw "$file failed" }
    $text
}

$groups = Invoke-AsUser "$env:SystemRoot\System32\whoami.exe" @('/user', '/groups')
if ($groups -notmatch $name) { throw 'the program runs as another user' }
if ($groups -match 'S-1-5-32-544\b') { throw 'the user is an administrator' }

$result = Invoke-AsUser (Join-Path $directory 'program.exe') @('https://github.com/')
if ($result -notmatch '(?m)^https System: trusted') { throw 'the roots of the system do not work' }
