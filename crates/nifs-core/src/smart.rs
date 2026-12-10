use serde::{Deserialize, Serialize};
use std::process::Command;

use crate::error::{Result, NifsError};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SmartHealth {
    Healthy,
    Warning,
    Critical,
    Unavailable,
}

impl SmartHealth {
    pub fn as_str(&self) -> &'static str {
        match self {
            SmartHealth::Healthy => "HEALTHY",
            SmartHealth::Warning => "WARNING",
            SmartHealth::Critical => "CRITICAL",
            SmartHealth::Unavailable => "UNAVAILABLE",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmartAttribute {
    pub id: u64,
    pub name: String,
    pub value: u64,
    pub worst: u64,
    pub thresh: u64,
    pub raw_string: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmartReport {
    pub device: String,
    pub model: Option<String>,
    pub serial: Option<String>,
    pub smart_passed: Option<bool>,
    pub temperature_c: Option<i64>,
    pub power_on_hours: Option<u64>,
    pub wear_pct: Option<u64>,
    pub rotation_rate: Option<u64>,
    pub firmware_version: Option<String>,
    pub reallocated_sectors: u64,
    pub pending_sectors: u64,
    pub offline_uncorrectable: u64,
    pub reported_uncorrectable: u64,
    pub nvme_media_errors: u64,
    pub nvme_critical_warning: u64,
    pub health: SmartHealth,
    pub reasons: Vec<String>,
    pub attributes: Vec<SmartAttribute>,
}

fn find_smartctl_binary() -> &'static str {
    #[cfg(windows)]
    {
        if std::path::Path::new(r"C:\Program Files\smartmontools\bin\smartctl.exe").exists() {
            return r"C:\Program Files\smartmontools\bin\smartctl.exe";
        }
        if std::path::Path::new(r"C:\Program Files (x86)\smartmontools\bin\smartctl.exe").exists() {
            return r"C:\Program Files (x86)\smartmontools\bin\smartctl.exe";
        }
    }
    "smartctl"
}

/// Converts Windows `\\.\PhysicalDriveN` paths to `/dev/pdN` which `smartctl.exe` requires.
fn normalize_smartctl_device(device: &str) -> String {
    #[cfg(windows)]
    {
        if let Some(num) = device.to_ascii_lowercase().strip_prefix(r"\\.\physicaldrive") {
            return format!("/dev/pd{num}");
        }
    }
    device.to_string()
}

/// Runs `smartctl -a -j <device>` and parses the JSON output into a `SmartReport`.
/// Works cross-platform on Windows, Linux, and macOS whenever `smartmontools` is installed.
pub fn poll_smartctl(device: &str) -> Result<SmartReport> {
    poll_smartctl_inner(device, false)?
        .ok_or_else(|| NifsError::Disk(format!("smartctl returned no data for '{device}'")))
}

/// Spin-down-friendly SMART poll: passes `-n standby` so sleeping HDDs are NOT woken up.
/// Returns `Ok(None)` if the drive is currently in STANDBY/SLEEP mode.
pub fn poll_smartctl_if_awake(device: &str) -> Result<Option<SmartReport>> {
    poll_smartctl_inner(device, true)
}

/// Puts an awake HDD into standby/sleep mode using `smartctl -n standby -s standby,now <device>`.
/// Returns `Ok(true)` if the drive was awake and sent to standby, or `Ok(false)` if it was already
/// in standby (exit code 2). Never wakes an already-sleeping drive.
pub fn put_disk_to_standby(device: &str) -> Result<bool> {
    let bin = find_smartctl_binary();
    let dev_arg = normalize_smartctl_device(device);
    let output = Command::new(bin)
        .args(["-n", "standby", "-s", "standby,now", &dev_arg])
        .output()
        .map_err(|e| {
            NifsError::Disk(format!(
                "failed to invoke {bin} standby for '{dev_arg}': {e}"
            ))
        })?;
    if output.status.code() == Some(2) {
        return Ok(false);
    }
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        return Err(NifsError::Disk(format!(
            "smartctl standby failed for '{dev_arg}' (code {:?}): {} {}",
            output.status.code(),
            stderr.trim(),
            stdout.trim()
        )));
    }
    Ok(true)
}

/// Checks whether a drive is currently in STANDBY/SLEEP mode using `smartctl -n standby -i <device>`
/// without waking it. Returns `Ok(true)` if the drive is sleeping, `Ok(false)` if awake.
pub fn is_disk_in_standby(device: &str) -> Result<bool> {
    let bin = find_smartctl_binary();
    let dev_arg = normalize_smartctl_device(device);
    let output = Command::new(bin)
        .args(["-n", "standby", "-i", &dev_arg])
        .output()
        .map_err(|e| {
            NifsError::Disk(format!(
                "failed to check standby for '{dev_arg}': {e}"
            ))
        })?;
    Ok(output.status.code() == Some(2))
}

fn poll_smartctl_inner(device: &str, nocheck_standby: bool) -> Result<Option<SmartReport>> {
    let bin = find_smartctl_binary();
    let dev_arg = normalize_smartctl_device(device);
    let mut args = Vec::with_capacity(5);
    if nocheck_standby {
        args.push("-n");
        args.push("standby");
    }
    args.push("-a");
    args.push("-j");
    args.push(&dev_arg);
    let output = Command::new(bin)
        .args(&args)
        .output()
        .map_err(|e| {
            NifsError::Disk(format!(
                "failed to invoke {bin} for '{dev_arg}' (is smartmontools installed?): {e}"
            ))
        })?;

    // smartctl exit code 2 (bit 1 only) means the drive is in STANDBY/SLEEP — leave it sleeping!
    if nocheck_standby && output.status.code() == Some(2) {
        return Ok(None);
    }

    // Note: smartctl uses bitmask exit codes (non-zero can still have valid JSON with failing SMART!)
    let stdout = String::from_utf8_lossy(&output.stdout);
    if stdout.trim().is_empty() {
        return Ok(Some(SmartReport {
            device: device.to_string(),
            model: None,
            serial: None,
            smart_passed: None,
            temperature_c: None,
            power_on_hours: None,
            wear_pct: None,
            rotation_rate: None,
            firmware_version: None,
            reallocated_sectors: 0,
            pending_sectors: 0,
            offline_uncorrectable: 0,
            reported_uncorrectable: 0,
            nvme_media_errors: 0,
            nvme_critical_warning: 0,
            health: SmartHealth::Unavailable,
            reasons: vec!["smartctl returned empty output".to_string()],
            attributes: Vec::new(),
        }));
    }

    parse_smartctl_json(device, &stdout).map(Some)
}

/// Pure-Rust parser for `smartctl -a -j` output (both ATA/SATA and NVMe).
pub fn parse_smartctl_json(device: &str, json_str: &str) -> Result<SmartReport> {
    let v: serde_json::Value = serde_json::from_str(json_str)?;

    let model = v.get("model_name").and_then(|x| x.as_str()).map(str::to_string);
    let serial = v.get("serial_number").and_then(|x| x.as_str()).map(str::to_string);
    let smart_passed = v
        .get("smart_status")
        .and_then(|s| s.get("passed"))
        .and_then(|b| b.as_bool());
    let temperature_c = v
        .get("temperature")
        .and_then(|t| t.get("current"))
        .and_then(|c| c.as_i64());
    let power_on_hours = v
        .get("power_on_time")
        .and_then(|p| p.get("hours"))
        .and_then(|h| h.as_u64());
    let rotation_rate = v.get("rotation_rate").and_then(|r| r.as_u64());
    let firmware_version = v
        .get("firmware_version")
        .and_then(|f| f.as_str())
        .map(str::to_string);

    let mut reallocated_sectors = 0u64;
    let mut pending_sectors = 0u64;
    let mut offline_uncorrectable = 0u64;
    let mut reported_uncorrectable = 0u64;
    let mut wear_pct: Option<u64> = None;
    let mut attributes = Vec::new();

    if let Some(table) = v
        .get("ata_smart_attributes")
        .and_then(|a| a.get("table"))
        .and_then(|t| t.as_array())
    {
        for attr in table {
            let id = attr.get("id").and_then(|x| x.as_u64()).unwrap_or(0);
            let name = attr
                .get("name")
                .and_then(|x| x.as_str())
                .unwrap_or("Unknown")
                .to_string();
            let value = attr.get("value").and_then(|x| x.as_u64()).unwrap_or(0);
            let worst = attr.get("worst").and_then(|x| x.as_u64()).unwrap_or(0);
            let thresh = attr.get("thresh").and_then(|x| x.as_u64()).unwrap_or(0);
            let raw_val = attr
                .get("raw")
                .and_then(|r| r.get("value"))
                .and_then(|x| x.as_u64())
                .unwrap_or(0);
            let raw_string = attr
                .get("raw")
                .and_then(|r| r.get("string"))
                .and_then(|x| x.as_str())
                .map(str::to_string)
                .unwrap_or_else(|| raw_val.to_string());

            attributes.push(SmartAttribute {
                id,
                name,
                value,
                worst,
                thresh,
                raw_string,
            });

            match id {
                5 => reallocated_sectors = raw_val,
                187 => reported_uncorrectable = raw_val,
                197 => pending_sectors = raw_val,
                198 => offline_uncorrectable = raw_val,
                // Common SSD Wear / Life Remaining attributes (normalized 100 -> 0)
                177 | 202 | 231 | 233 | 245 if wear_pct.is_none() => {
                    if (1..=100).contains(&value) {
                        wear_pct = Some(100 - value);
                    }
                }
                _ => {}
            }
        }
    }

    let nvme_log = v.get("nvme_smart_health_information_log");
    let nvme_media_errors = nvme_log
        .and_then(|l| l.get("media_errors"))
        .and_then(|x| x.as_u64())
        .unwrap_or(0);
    let nvme_critical_warning = nvme_log
        .and_then(|l| l.get("critical_warning"))
        .and_then(|x| x.as_u64())
        .unwrap_or(0);
    if let Some(pct_used) = nvme_log
        .and_then(|l| l.get("percentage_used"))
        .and_then(|x| x.as_u64())
    {
        wear_pct = Some(pct_used);
    }

    let mut reasons = Vec::new();
    let mut health = SmartHealth::Healthy;

    if smart_passed == Some(false) {
        health = SmartHealth::Critical;
        reasons.push("SMART overall-health self-assessment FAILED".to_string());
    }
    if nvme_critical_warning > 0 {
        health = SmartHealth::Critical;
        reasons.push(format!("NVMe critical_warning = {nvme_critical_warning}"));
    }
    if offline_uncorrectable > 0 {
        health = SmartHealth::Critical;
        reasons.push(format!("Offline_Uncorrectable = {offline_uncorrectable}"));
    }
    if pending_sectors >= 8 {
        health = SmartHealth::Critical;
        reasons.push(format!("Current_Pending_Sector = {pending_sectors} (>= 8)"));
    } else if pending_sectors > 0 {
        if health == SmartHealth::Healthy {
            health = SmartHealth::Warning;
        }
        reasons.push(format!("Current_Pending_Sector = {pending_sectors}"));
    }
    if reallocated_sectors >= 32 {
        health = SmartHealth::Critical;
        reasons.push(format!("Reallocated_Sector_Ct = {reallocated_sectors} (>= 32)"));
    } else if reallocated_sectors > 0 {
        if health == SmartHealth::Healthy {
            health = SmartHealth::Warning;
        }
        reasons.push(format!("Reallocated_Sector_Ct = {reallocated_sectors}"));
    }
    if reported_uncorrectable > 0 {
        if health == SmartHealth::Healthy {
            health = SmartHealth::Warning;
        }
        reasons.push(format!("Reported_Uncorrect = {reported_uncorrectable}"));
    }
    if nvme_media_errors > 0 {
        health = SmartHealth::Critical;
        reasons.push(format!("NVMe media_errors = {nvme_media_errors}"));
    }
    if let Some(temp) = temperature_c {
        if temp >= 60 {
            health = SmartHealth::Critical;
            reasons.push(format!("Temperature critical: {temp}C"));
        } else if temp >= 52 {
            if health == SmartHealth::Healthy {
                health = SmartHealth::Warning;
            }
            reasons.push(format!("Temperature elevated: {temp}C"));
        }
    }

    Ok(SmartReport {
        device: device.to_string(),
        model,
        serial,
        smart_passed,
        temperature_c,
        power_on_hours,
        wear_pct,
        rotation_rate,
        firmware_version,
        reallocated_sectors,
        pending_sectors,
        offline_uncorrectable,
        reported_uncorrectable,
        nvme_media_errors,
        nvme_critical_warning,
        health,
        reasons,
        attributes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smart_json_parsing_ata_and_nvme() {
        let healthy_ata = r#"{
            "model_name": "WDC WD120EDAZ",
            "serial_number": "WD-12345",
            "smart_status": { "passed": true },
            "temperature": { "current": 34 },
            "ata_smart_attributes": {
                "table": [
                    { "id": 5, "name": "Reallocated_Sector_Ct", "raw": { "value": 0 } },
                    { "id": 197, "name": "Current_Pending_Sector", "raw": { "value": 0 } },
                    { "id": 198, "name": "Offline_Uncorrectable", "raw": { "value": 0 } }
                ]
            }
        }"#;
        let rep = parse_smartctl_json("/dev/sda", healthy_ata).unwrap();
        assert_eq!(rep.health, SmartHealth::Healthy);
        assert_eq!(rep.temperature_c, Some(34));

        let failing_ata = r#"{
            "model_name": "ST12000VN0008",
            "smart_status": { "passed": true },
            "temperature": { "current": 41 },
            "ata_smart_attributes": {
                "table": [
                    { "id": 5, "name": "Reallocated_Sector_Ct", "raw": { "value": 40 } },
                    { "id": 197, "name": "Current_Pending_Sector", "raw": { "value": 2 } },
                    { "id": 198, "name": "Offline_Uncorrectable", "raw": { "value": 1 } }
                ]
            }
        }"#;
        let rep = parse_smartctl_json("/dev/sdb", failing_ata).unwrap();
        assert_eq!(rep.health, SmartHealth::Critical);
        assert_eq!(rep.reallocated_sectors, 40);
        assert_eq!(rep.offline_uncorrectable, 1);

        let failing_nvme = r#"{
            "model_name": "Samsung 990 PRO",
            "smart_status": { "passed": true },
            "temperature": { "current": 45 },
            "nvme_smart_health_information_log": {
                "critical_warning": 0,
                "media_errors": 3
            }
        }"#;
        let rep = parse_smartctl_json("/dev/nvme0", failing_nvme).unwrap();
        assert_eq!(rep.health, SmartHealth::Critical);
        assert_eq!(rep.nvme_media_errors, 3);
    }
}
