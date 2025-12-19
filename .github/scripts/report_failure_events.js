#!/usr/bin/env node

const https = require("https")

function required(name) {
  const v = process.env[name]
  if (!v) {
    console.error(`Missing env var ${name}`)
    process.exit(1)
  }
  return v
}

const DD_API_KEY = required("DD_API_KEY")

const payload = {
  data: {
    attributes: {
      services: [process.env.SERVICE_NAME || "unknown"],
      team: process.env.TEAM_NAME || "unknown",
      env: process.env.environment || "unknown",
      name: "Deployment failed",
      severity: "High",
      started_at: Date.now() * 1e6,
      git: {
        commit_sha: process.env.GITHUB_SHA,
        repository_url: process.env.REPO_URL
      }
    }
  }
}

const data = JSON.stringify(payload)

const options = {
  hostname: "api.datadoghq.com",
  path: "/api/v2/dora/failure",
  method: "POST",
  headers: {
    "DD-API-KEY": DD_API_KEY,
    "Content-Type": "application/json",
    "Content-Length": Buffer.byteLength(data),
    "User-Agent": `Datadog failure Agent/${process.env.SERVICE_NAME || "unknown"}`
  }
}

// Retry wrapper
function sendRequest(retries = 3) {
  const req = https.request(options, (res) => {
    let body = ""
    res.on("data", (chunk) => (body += chunk))
    res.on("end", () => {
      console.log("Datadog status:", res.statusCode)
      console.log("Datadog response:", body)
      if (res.statusCode >= 400) {
        if (retries > 0) {
          console.warn(`Retrying request... attempts left: ${retries}`)
          sendRequest(retries - 1)
        } else {
          process.exit(1)
        }
      }
    })
  })

  req.on("error", (e) => {
    console.error("Request error occurred:", e.message || e)
    if (retries > 0) {
      console.warn(`Retrying request... attempts left: ${retries}`)
      sendRequest(retries - 1)
    } else {
      process.exit(1)
    }
  })

  req.write(data)
  req.end()
}

sendRequest()
