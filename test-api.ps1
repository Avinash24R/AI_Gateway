
$ErrorActionPreference = "Stop"

$BaseUrl = "http://localhost:3421"
$Passed = 0
$Failed = 0

function Test-Api {
    param(
        [string]$Name,
        [string]$Method,
        [string]$Url,
        [int]$ExpectedStatus,
        [string]$Body = "",
        [scriptblock]$Validate = { param($status, $headers, $json) $true }
    )

    Write-Host "`nTEST: $Name" -ForegroundColor Cyan

    try {
        $requestParams = @{
            Uri             = $Url
            Method          = $Method
            UseBasicParsing = $true
            ErrorAction     = "Stop"
        }

        if ($Body -ne "") {
            $requestParams.ContentType = "application/json"
            $requestParams.Body = $Body
        }

        $status = 0
        $headers = @{}
        $responseBody = ""

        try {
            $response = Invoke-WebRequest @requestParams
            $status = [int]$response.StatusCode
            $responseBody = $response.Content

            foreach ($key in $response.Headers.Keys) {
                $headers[$key.ToLowerInvariant()] =
                    [string]$response.Headers[$key]
            }
        }
        catch {
            # Windows PowerShell 5.1 exposes HTTP errors differently
            # from PowerShell 7. Do not depend on HttpResponseMessage.
            $webResponse = $_.Exception.Response

            if ($null -eq $webResponse) {
                throw
            }

            $status = [int]$webResponse.StatusCode

            foreach ($key in $webResponse.Headers.AllKeys) {
                $headers[$key.ToLowerInvariant()] =
                    [string]$webResponse.Headers[$key]
            }

            if ($_.ErrorDetails.Message) {
                $responseBody = $_.ErrorDetails.Message
            }
            else {
                $reader = [System.IO.StreamReader]::new(
                    $webResponse.GetResponseStream()
                )
                $responseBody = $reader.ReadToEnd()
                $reader.Dispose()
            }
        }

        $json = $null
        if (-not [string]::IsNullOrWhiteSpace($responseBody)) {
            try {
                $json = $responseBody | ConvertFrom-Json
            }
            catch {
                $json = $null
            }
        }

        if ($status -ne $ExpectedStatus) {
            throw "Expected HTTP $ExpectedStatus, got HTTP $status. Body: $responseBody"
        }

        if (-not (& $Validate $status $headers $json)) {
            throw "Response validation failed. HTTP $status. Body: $responseBody"
        }

        Write-Host "PASS - HTTP $status" -ForegroundColor Green
        $script:Passed++
    }
    catch {
        Write-Host "FAIL - $($_.Exception.Message)" -ForegroundColor Red
        $script:Failed++
    }
}

# 1. Health endpoint
Test-Api `
    -Name "Health endpoint" `
    -Method GET `
    -Url "$BaseUrl/health" `
    -ExpectedStatus 200

# 2. Valid chat completion
$validBody = @{
    model = "phi3:mini"
    messages = @(
        @{ role = "user"; content = "Explain backpressure in one sentence." }
    )
    stream = $false
} | ConvertTo-Json -Depth 5 -Compress

Test-Api `
    -Name "Valid chat completion" `
    -Method POST `
    -Url "$BaseUrl/v1/chat/completions" `
    -ExpectedStatus 200 `
    -Body $validBody `
    -Validate {
        param($status, $headers, $json)

        $hasContent = (
            $null -ne $json.choices -and
            $json.choices.Count -gt 0 -and
            -not [string]::IsNullOrWhiteSpace(
                $json.choices[0].message.content
            )
        )

        $hasUsage = $null -ne $json.usage
        $hasRequestId = (
            $headers.ContainsKey("x-request-id") -and
            -not [string]::IsNullOrWhiteSpace($headers["x-request-id"])
        )

        return ($hasContent -and $hasUsage -and $hasRequestId)
    }

# 3. Invalid temperature
$invalidTemperatureBody = @{
    model = "phi3:mini"
    messages = @(
        @{ role = "user"; content = "Hello" }
    )
    temperature = 3.0
} | ConvertTo-Json -Depth 5 -Compress

Test-Api `
    -Name "Reject invalid temperature" `
    -Method POST `
    -Url "$BaseUrl/v1/chat/completions" `
    -ExpectedStatus 400 `
    -Body $invalidTemperatureBody `
    -Validate {
        param($status, $headers, $json)

        $sameRequestId = (
            $headers.ContainsKey("x-request-id") -and
            $null -ne $json.error -and
            $json.error.request_id -eq $headers["x-request-id"]
        )

        return (
            $json.error.code -eq "invalid_request" -and
            $sameRequestId
        )
    }

# 4. Malformed JSON
Test-Api `
    -Name "Reject malformed JSON" `
    -Method POST `
    -Url "$BaseUrl/v1/chat/completions" `
    -ExpectedStatus 400 `
    -Body '{"model":' `
    -Validate {
        param($status, $headers, $json)

        $headerId = $headers["x-request-id"]

        return (
            $null -ne $json.error -and
            $json.error.code -eq "invalid_json" -and
            -not [string]::IsNullOrWhiteSpace($headerId) -and
            $json.error.request_id -eq $headerId
        )
    }

# 5. Reject request body larger than 256 KiB
$largeContent = "A" * (270 * 1024)

$largeBody = @{
    model = "phi3:mini"
    messages = @(
        @{
            role = "user"
            content = $largeContent
        }
    )
} | ConvertTo-Json -Depth 5 -Compress

Test-Api `
    -Name "Reject oversized request body" `
    -Method POST `
    -Url "$BaseUrl/v1/chat/completions" `
    -ExpectedStatus 413 `
    -Body $largeBody `
    -Validate {
        param($status, $headers, $json)

        $headerId = $headers["x-request-id"]

        return (
            -not [string]::IsNullOrWhiteSpace($headerId)
        )
    }


# Summary
Write-Host "`n============================"
Write-Host "TEST SUMMARY" -ForegroundColor Cyan
Write-Host "Passed: $Passed" -ForegroundColor Green
Write-Host "Failed: $Failed" -ForegroundColor Red
Write-Host "============================"

if ($Failed -gt 0) {
    exit 1
}

exit 0
