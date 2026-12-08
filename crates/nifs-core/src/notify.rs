use std::io::Write;
use std::process::{Command, Stdio};

use crate::config::NotificationConfig;

/// Returns true if an alert of `severity` meets the configured `min_severity` threshold.
pub fn should_notify(cfg: &NotificationConfig, severity: &str) -> bool {
    let sev = severity.trim().to_ascii_uppercase();
    let min = cfg.min_severity.trim().to_ascii_uppercase();
    if min == "WARNING" || min == "WARN" {
        matches!(sev.as_str(), "WARNING" | "WARN" | "CRITICAL" | "ERROR")
    } else {
        matches!(sev.as_str(), "CRITICAL" | "ERROR")
    }
}

/// Returns true if at least one notification channel is configured.
pub fn any_channel_configured(cfg: &NotificationConfig) -> bool {
    !cfg.webhook_url.trim().is_empty()
        || (!cfg.smtp_host.trim().is_empty() && !cfg.smtp_to.trim().is_empty())
        || !cfg.custom_command.trim().is_empty()
}

/// Dispatches an alert notification across all configured channels (Webhook, SMTP Email, Custom Command).
/// Returns a per-channel status summary (`Ok(vec_of_results)` or `Err(combined_errors)`).
pub fn dispatch_alert_notifications(
    cfg: &NotificationConfig,
    pool_name: &str,
    severity: &str,
    message: &str,
) -> Result<Vec<String>, Vec<String>> {
    let title = format!("NIFS [{}] — Pool '{}'", severity.to_uppercase(), pool_name);
    let mut successes = Vec::new();
    let mut errors = Vec::new();

    if !cfg.webhook_url.trim().is_empty() {
        match send_webhook(cfg.webhook_url.trim(), pool_name, severity, &title, message) {
            Ok(()) => successes.push("Webhook sent".to_string()),
            Err(e) => errors.push(format!("Webhook failed: {e}")),
        }
    }

    if !cfg.smtp_host.trim().is_empty() && !cfg.smtp_to.trim().is_empty() {
        match send_smtp_email(cfg, &title, message) {
            Ok(()) => successes.push(format!("Email sent to {}", cfg.smtp_to.trim())),
            Err(e) => errors.push(format!("SMTP failed: {e}")),
        }
    }

    if !cfg.custom_command.trim().is_empty() {
        match run_custom_command(cfg.custom_command.trim(), pool_name, severity, &title, message) {
            Ok(()) => successes.push("Custom command executed".to_string()),
            Err(e) => errors.push(format!("Custom command failed: {e}")),
        }
    }

    if !errors.is_empty() && successes.is_empty() {
        Err(errors)
    } else if !errors.is_empty() {
        // Partial success — include both so caller can log clearly
        let mut combined = successes;
        combined.extend(errors);
        Err(combined)
    } else {
        Ok(successes)
    }
}

/// Fires notifications asynchronously on a background thread (non-blocking for alert callers).
pub fn spawn_alert_notification(
    cfg: NotificationConfig,
    pool_name: String,
    severity: String,
    message: String,
) {
    if !any_channel_configured(&cfg) || !should_notify(&cfg, &severity) {
        return;
    }
    std::thread::spawn(move || {
        if let Err(errs) = dispatch_alert_notifications(&cfg, &pool_name, &severity, &message) {
            eprintln!("[nifs] Notification delivery warning: {}", errs.join("; "));
        }
    });
}

fn send_webhook(
    url: &str,
    pool_name: &str,
    severity: &str,
    title: &str,
    message: &str,
) -> Result<(), String> {
    let url_l = url.to_ascii_lowercase();
    let is_discord = url_l.contains("discord.com/api/webhooks")
        || url_l.contains("discordapp.com/api/webhooks");
    let is_ntfy = url_l.contains("ntfy.sh/") || url_l.contains("/ntfy/");

    let curl_bin = if cfg!(windows) { "curl.exe" } else { "curl" };
    let mut cmd = Command::new(curl_bin);
    cmd.args(["-sS", "--fail-with-body", "--max-time", "15", "-X", "POST"]);

    let body = if is_ntfy {
        let prio = if severity.eq_ignore_ascii_case("CRITICAL") {
            "urgent"
        } else {
            "default"
        };
        cmd.args([
            "-H",
            &format!("Title: {title}"),
            "-H",
            &format!("Priority: {prio}"),
            "-H",
            "Tags: warning,computer",
        ]);
        message.to_string()
    } else if is_discord {
        cmd.args(["-H", "Content-Type: application/json"]);
        serde_json::json!({
            "content": format!("**{}**\n{}", title, message)
        })
        .to_string()
    } else {
        cmd.args(["-H", "Content-Type: application/json"]);
        serde_json::json!({
            "pool": pool_name,
            "severity": severity,
            "title": title,
            "message": message
        })
        .to_string()
    };

    cmd.args(["--data-binary", "@-", url])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = cmd
        .spawn()
        .map_err(|e| format!("failed to launch {curl_bin}: {e}"))?;
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(body.as_bytes());
    }
    let out = child
        .wait_with_output()
        .map_err(|e| format!("curl wait failed: {e}"))?;
    if out.status.success() {
        Ok(())
    } else {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        let stdout = String::from_utf8_lossy(&out.stdout).trim().to_string();
        Err(if !stderr.is_empty() { stderr } else { stdout })
    }
}

fn send_smtp_email(cfg: &NotificationConfig, subject: &str, body: &str) -> Result<(), String> {
    let host = cfg.smtp_host.trim();
    let port = if cfg.smtp_port == 0 { 587 } else { cfg.smtp_port };
    let user = cfg.smtp_user.trim();
    let pass = &cfg.smtp_pass;
    let from = if cfg.smtp_from.trim().is_empty() {
        user
    } else {
        cfg.smtp_from.trim()
    };
    let to = cfg.smtp_to.trim();

    if from.is_empty() || to.is_empty() {
        return Err("SMTP 'From' (or Username) and 'To' email addresses are required.".into());
    }

    #[cfg(windows)]
    {
        let ps = r#"
            $ErrorActionPreference = 'Stop'
            $smtp = New-Object System.Net.Mail.SmtpClient($env:NIFS_SMTP_HOST, [int]$env:NIFS_SMTP_PORT)
            $smtp.EnableSsl = ([int]$env:NIFS_SMTP_PORT -ne 25)
            $smtp.Timeout = 15000
            if ($env:NIFS_SMTP_USER) {
                $smtp.Credentials = New-Object System.Net.NetworkCredential($env:NIFS_SMTP_USER, $env:NIFS_SMTP_PASS)
            }
            $msg = New-Object System.Net.Mail.MailMessage($env:NIFS_SMTP_FROM, $env:NIFS_SMTP_TO, $env:NIFS_SMTP_SUBJ, $env:NIFS_SMTP_BODY)
            $smtp.Send($msg)
            $msg.Dispose()
            $smtp.Dispose()
        "#;
        let out = Command::new("powershell")
            .args(["-NoProfile", "-NonInteractive", "-Command", ps])
            .env("NIFS_SMTP_HOST", host)
            .env("NIFS_SMTP_PORT", port.to_string())
            .env("NIFS_SMTP_USER", user)
            .env("NIFS_SMTP_PASS", pass)
            .env("NIFS_SMTP_FROM", from)
            .env("NIFS_SMTP_TO", to)
            .env("NIFS_SMTP_SUBJ", subject)
            .env("NIFS_SMTP_BODY", body)
            .output()
            .map_err(|e| format!("failed to launch powershell for SMTP: {e}"))?;
        if out.status.success() {
            Ok(())
        } else {
            Err(String::from_utf8_lossy(&out.stderr).trim().to_string())
        }
    }

    #[cfg(not(windows))]
    {
        let scheme = if port == 465 { "smtps" } else { "smtp" };
        let url = format!("{scheme}://{host}:{port}");
        let mut cmd = Command::new("curl");
        cmd.args(["-sS", "--max-time", "15", "--url", &url]);
        if port != 25 {
            cmd.arg("--ssl-reqd");
        }
        cmd.args(["--mail-from", from, "--mail-rcpt", to]);
        if !user.is_empty() {
            cmd.args(["--user", &format!("{user}:{pass}")]);
        }
        cmd.args(["--upload-file", "-"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let rfc2822 = format!(
            "From: {from}\r\nTo: {to}\r\nSubject: {subject}\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n{body}\r\n"
        );
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("failed to launch curl for SMTP: {e}"))?;
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(rfc2822.as_bytes());
        }
        let out = child
            .wait_with_output()
            .map_err(|e| format!("curl SMTP wait failed: {e}"))?;
        if out.status.success() {
            Ok(())
        } else {
            Err(String::from_utf8_lossy(&out.stderr).trim().to_string())
        }
    }
}

fn run_custom_command(
    command: &str,
    pool_name: &str,
    severity: &str,
    title: &str,
    message: &str,
) -> Result<(), String> {
    let mut cmd = if cfg!(windows) {
        let mut c = Command::new("cmd");
        c.args(["/C", command]);
        c
    } else {
        let mut c = Command::new("sh");
        c.args(["-c", command]);
        c
    };
    let out = cmd
        .env("NIFS_POOL_NAME", pool_name)
        .env("NIFS_ALERT_SEVERITY", severity)
        .env("NIFS_ALERT_TITLE", title)
        .env("NIFS_ALERT_MESSAGE", message)
        .output()
        .map_err(|e| format!("failed to run command: {e}"))?;
    if out.status.success() {
        Ok(())
    } else {
        let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
        Err(format!(
            "exit code {:?}{}",
            out.status.code(),
            if err.is_empty() {
                String::new()
            } else {
                format!(": {err}")
            }
        ))
    }
}
