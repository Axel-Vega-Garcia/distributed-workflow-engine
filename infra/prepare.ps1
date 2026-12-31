# Local setup only. Never contact AWS, sign in, or run Terraform here.
$ErrorActionPreference = 'Stop'
$root = Join-Path $PSScriptRoot 'aws'
foreach ($old in 'terraform.tfstate', 'terraform.tfstate.d', 'terraform.tfstate.backup') {
    if (Test-Path -LiteralPath (Join-Path $root $old)) {
        throw "Existing state detected. Review its location before initializing another backend."
    }
}

$path = Join-Path $root 'private'
$user = [Security.Principal.WindowsIdentity]::GetCurrent().User
$system = [Security.Principal.SecurityIdentifier]::new('S-1-5-18')
if (!(Test-Path -LiteralPath $path)) {
    $dir = New-Item -ItemType Directory -Path $path
    $acl = Get-Acl -LiteralPath $dir.FullName
    $acl.SetAccessRuleProtection($true, $false)
    foreach ($sid in $user, $system) {
        $acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new(
            $sid, 'FullControl', 'ContainerInherit,ObjectInherit', 'None', 'Allow'))
    }
    Set-Acl -LiteralPath $dir.FullName -AclObject $acl
}

$dir = Get-Item -LiteralPath $path
if (!$dir.PSIsContainer -or ($dir.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
    throw 'Expected a local directory, not a link.'
}
$acl = Get-Acl -LiteralPath $path
$rules = $acl.GetAccessRules($true, $true, [Security.Principal.SecurityIdentifier])
if (!$acl.AreAccessRulesProtected -or ($rules | Where-Object {
    $_.AccessControlType -eq 'Allow' -and $_.IdentityReference -notin @($user, $system)
})) {
    throw 'Verify private directory permissions before storing any plans or state.'
}
Write-Output "Private Terraform directory: $path"
