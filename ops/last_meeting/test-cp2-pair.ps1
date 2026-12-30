# Owner runs locally. Never share the Firebase token or full response bodies.
$ErrorActionPreference = 'Stop'
$urls = [ordered]@{
    baseline = 'https://last-meeting-cp2-baseline---nfl-games-app-dev-ids7lwjjta-uc.a.run.app'
    candidate = 'https://last-meeting-cp2-candidate---nfl-games-app-dev-ids7lwjjta-uc.a.run.app'
}
$games = @('20251207_NO@TB', '20251005_DEN@PHI')

function Invoke-CP2Game($mode, $game) {
    $started = [DateTime]::UtcNow.ToString('o')
    $watch = [System.Diagnostics.Stopwatch]::StartNew()
    try {
        $response = Invoke-WebRequest -UseBasicParsing -Uri "$($urls[$mode])/game/$game" -Headers @{ Authorization = "Bearer $token" } -MaximumRedirection 0 -TimeoutSec 180
        $watch.Stop()
        return [PSCustomObject]@{
            StartedUtc = $started; EndedUtc = [DateTime]::UtcNow.ToString('o')
            HTTP = [int]$response.StatusCode
            DurationMs = $watch.ElapsedMilliseconds
            Bytes = [System.Text.Encoding]::UTF8.GetByteCount($response.Content)
            Body = ($response.Content | ConvertFrom-Json)
        }
    } catch {
        $watch.Stop()
        $status = $null
        if ($null -ne $_.Exception.Response) { $status = [int]$_.Exception.Response.StatusCode }
        return [PSCustomObject]@{
            StartedUtc = $started; EndedUtc = [DateTime]::UtcNow.ToString('o')
            HTTP = $status; DurationMs = $watch.ElapsedMilliseconds; Bytes = $null; Body = $null
            ErrorType = $_.Exception.GetType().Name
        }
    }
}

$secret = Read-Host 'Paste your Firebase Bearer token (hidden)' -AsSecureString
try {
    $token = [System.Net.NetworkCredential]::new('', $secret).Password.Trim() -replace '^Bearer\s+', ''
    if ([string]::IsNullOrWhiteSpace($token)) { throw 'No token entered.' }
    $results = @()
    $stop = $false
    for ($round = 1; $round -le 4 -and -not $stop; $round++) {
        foreach ($game in $games) {
            $order = if ($round % 2 -eq 1) { @('baseline','candidate') } else { @('candidate','baseline') }
            $pair = @{}
            foreach ($mode in $order) {
                Write-Host "Round $round/4 | $game | $mode"
                $pair[$mode] = Invoke-CP2Game $mode $game
                if ($pair[$mode].HTTP -ne 200) {
                    [PSCustomObject]@{
                        Round = $round; GameId = $game; Mode = $mode
                        StartedUtc = $pair[$mode].StartedUtc; EndedUtc = $pair[$mode].EndedUtc
                        HTTP = $pair[$mode].HTTP; DurationMs = $pair[$mode].DurationMs
                        ErrorType = $pair[$mode].ErrorType
                    } | ConvertTo-Json
                    $stop = $true
                    break
                }
            }
            if ($stop) { break }
            $b = $pair.baseline.Body
            $c = $pair.candidate.Body
            $bn = @($b.PSObject.Properties.Name)
            $cn = @($c.PSObject.Properties.Name)
            $added = @($cn | Where-Object { $_ -cnotin $bn })
            $removed = @($bn | Where-Object { $_ -cnotin $cn })
            $different = @($bn | Where-Object {
                $_ -cin $cn -and (
                    (ConvertTo-Json -InputObject $b.PSObject.Properties[$_].Value -Depth 100 -Compress) -cne
                    (ConvertTo-Json -InputObject $c.PSObject.Properties[$_].Value -Depth 100 -Compress)
                )
            })
            $bPresent = 'previous_meeting' -cin $bn
            $cPresent = 'previous_meeting' -cin $cn
            $prior = $c.previous_meeting
            $expected = if ($game -eq $games[0]) {
                $null -ne $prior -and $prior.game_id -ceq '20251026_TB@NO' -and
                    $prior.game_date -ceq '2025-10-26' -and $prior.away_team -ceq 'TB' -and
                    $prior.home_team -ceq 'NO' -and $prior.away_score -eq 23 -and $prior.home_score -eq 3
            } else { $null -eq $prior }
            $pass = (-not $bPresent -and $cPresent -and $expected -and $added.Count -eq 1 -and
                $added[0] -ceq 'previous_meeting' -and $removed.Count -eq 0 -and $different.Count -eq 0)
            $result = [PSCustomObject]@{
                Round = $round; GameId = $game; Order = ($order -join ',')
                BaselineHTTP = $pair.baseline.HTTP; CandidateHTTP = $pair.candidate.HTTP
                BaselineStartedUtc = $pair.baseline.StartedUtc; CandidateStartedUtc = $pair.candidate.StartedUtc
                BaselineEndedUtc = $pair.baseline.EndedUtc; CandidateEndedUtc = $pair.candidate.EndedUtc
                BaselineMs = $pair.baseline.DurationMs; CandidateMs = $pair.candidate.DurationMs
                BaselineBytes = $pair.baseline.Bytes; CandidateBytes = $pair.candidate.Bytes
                BaselineFieldPresent = $bPresent; CandidateFieldPresent = $cPresent
                PreviousMeeting = $prior; ExpectedMeeting = $expected
                AddedFields = $added; RemovedFields = $removed; DifferingExistingFields = $different
                Passed = $pass
            }
            $results += $result
            if (-not $pass) { $stop = $true; break }
        }
    }
    ConvertTo-Json -InputObject @($results) -Depth 15
} finally {
    Remove-Variable token, secret -ErrorAction SilentlyContinue
}
