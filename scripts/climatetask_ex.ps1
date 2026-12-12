# Register-ClimateTask.ps1

# 1. Set the project directory.
$repoPath = "{repo}"

# 2. Find the full path to Docker.
$dockerPath = (Get-Command docker.exe -ErrorAction Stop).Source

# 3. Define the command to run.
$action = New-ScheduledTaskAction `
    -Execute $dockerPath `
    -Argument "compose run --rm -T pipeline python -m src.pipeline --mode incremental" `
    -WorkingDirectory $repoPath

# 4. Run every day at 3:00 AM, using the laptop's local time.
$trigger = New-ScheduledTaskTrigger `
    -Daily `
    -At "3:00 AM"

# 5. Wake the laptop, run a missed task when available,
#    and avoid starting another run while one is active.
$settings = New-ScheduledTaskSettingsSet `
    -WakeToRun `
    -StartWhenAvailable `
    -MultipleInstances IgnoreNew

# 6. Run as your Windows account while you are signed in.
$principal = New-ScheduledTaskPrincipal `
    -UserId "$env:USERDOMAIN\$env:USERNAME" `
    -LogonType Interactive

# 7. Register the task. -Force updates it if it already exists.
Register-ScheduledTask `
    -TaskName "ClimateIncremental" `
    -TaskPath "\ClimatePipeline\" `
    -Description "Run the climate pipeline incrementally every day." `
    -Action $action `
    -Trigger $trigger `
    -Settings $settings `
    -Principal $principal `
    -Force