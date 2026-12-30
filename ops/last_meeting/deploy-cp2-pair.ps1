# Deploy the already-tested CP2 image only. No build, IAM change or traffic promotion.
$ErrorActionPreference = 'Stop'
$project = 'nfl-stream-406420'
$region = 'us-central1'
$service = 'nfl-games-app-dev'
$account = 'gamelens-dev-replay@nfl-stream-406420.iam.gserviceaccount.com'
$defaultRevision = 'nfl-games-app-dev-00160-gkt'
$originalRevision = 'nfl-games-app-dev-lm-cp2-ca5e73a'
$digest = 'sha256:296dc0c9f24769a1bdf95dd334bb024e32e9520c84e95666834a983434d8c3b6'
$image = "us-central1-docker.pkg.dev/$project/meow-main/dev@$digest"
$envVars = [ordered]@{
    GAMELENS_ENVIRONMENT = 'dev'
    GAMELENS_RUN_MODE = 'controlled_replay'
    GAMELENS_ACTIVE_SEASON = '2025'
    GAMELENS_REPLAY_DATE = '2025-09-18'
    GAMELENS_PROJECT_ID = $project
    GAMELENS_LEAGUE_DATASET = 'League_dev'
    GAMELENS_SCORES_DATASET = 'Scores_dev'
    GAMELENS_ANALYTICS_DATASET = 'Analytics_dev'
    GCS_BUCKET_NAME = 'nfl-stream-406420-gamelens-dev-raw'
}

function Get-ServiceTraffic {
    $json = & gcloud.cmd run services describe $service "--project=$project" "--region=$region" --format=json
    if ($LASTEXITCODE -ne 0) { throw 'Unable to read service traffic.' }
    $traffic = @(($json | ConvertFrom-Json).status.traffic)
    $total = ($traffic | ForEach-Object { [int]$_.percent } | Measure-Object -Sum).Sum
    $default = @($traffic | Where-Object { $_.revisionName -eq $defaultRevision })
    $original = @($traffic | Where-Object { $_.tag -eq 'last-meeting-cp2' -and $_.revisionName -eq $originalRevision })
    $legacy = @($traffic | Where-Object { $_.tag -eq 'claim-health-2026-3f4f' -and $_.revisionName -eq 'nfl-games-app-dev-00162-nec' })
    if ($total -ne 100 -or ($default | ForEach-Object { [int]$_.percent } | Measure-Object -Sum).Sum -ne 100 -or $original.Count -ne 1 -or $original[0].percent -gt 0 -or $legacy.Count -ne 1 -or $legacy[0].percent -gt 0) {
        throw 'Unexpected development traffic or tag configuration. Stopping without further changes.'
    }
    return $traffic
}

function Assert-TestRevision($mode, $revision, $traffic) {
    $tag = "last-meeting-cp2-$mode"
    $entry = @($traffic | Where-Object { $_.tag -eq $tag -and $_.revisionName -eq $revision })
    if ($entry.Count -ne 1 -or $entry[0].percent -gt 0 -or @($traffic | Where-Object { $_.revisionName -eq $revision -and $_.percent -gt 0 }).Count) {
        throw "Unexpected traffic for $revision."
    }
    $json = & gcloud.cmd run revisions describe $revision "--project=$project" "--region=$region" --format=json
    if ($LASTEXITCODE -ne 0) { throw "Unable to inspect $revision." }
    $details = $json | ConvertFrom-Json
    if ($details.spec.serviceAccountName -ne $account -or $details.status.imageDigest -notlike "*$digest") {
        throw "Unexpected identity or image for $revision."
    }
    $actual = @{}
    $details.spec.containers[0].env | ForEach-Object { $actual[$_.name] = $_.value }
    foreach ($name in $envVars.Keys) {
        if ($actual[$name] -ne $envVars[$name]) { throw "Unexpected setting $name for $revision." }
    }
    if ($actual['GAMELENS_LAST_MEETING_CP2_MODE'] -ne $mode) { throw "Unexpected mode for $revision." }
    $ready = @($details.status.conditions | Where-Object { $_.type -eq 'Ready' -and $_.status -eq 'True' })
    if ($ready.Count -ne 1) { throw "Revision $revision is not ready." }
    [PSCustomObject]@{
        Mode = $mode; Revision = $revision; TrafficPercent = 0
        URL = $entry[0].url; ServiceAccount = $account; ImageDigest = $digest
        Ready = $true; DefaultTrafficPercent = 100
    }
}

$traffic = @(Get-ServiceTraffic)
foreach ($mode in @('baseline', 'candidate')) {
    $suffix = if ($mode -eq 'baseline') { 'base' } else { 'cand' }
    $revision = "$service-lm-cp2-$suffix-ce2bba2"
    $tag = "last-meeting-cp2-$mode"
    $existing = @($traffic | Where-Object { $_.tag -eq $tag })
    if ($existing.Count -eq 0) {
        $envString = (($envVars.GetEnumerator() | ForEach-Object { "$($_.Key)=$($_.Value)" }) -join ',') + ",GAMELENS_LAST_MEETING_CP2_MODE=$mode"
        & gcloud.cmd run deploy $service "--project=$project" "--region=$region" "--image=$image" "--revision-suffix=lm-cp2-$suffix-ce2bba2" "--tag=$tag" --no-traffic "--service-account=$account" --cpu=1 --memory=4Gi --timeout=900s --concurrency=80 --min-instances=0 --max-instances=100 --cpu-boost "--update-env-vars=$envString" --quiet | Out-Host
        if ($LASTEXITCODE -ne 0) { throw "Deployment stopped for $mode." }
    }
    $traffic = @(Get-ServiceTraffic)
    Assert-TestRevision $mode $revision $traffic | ConvertTo-Json
}
