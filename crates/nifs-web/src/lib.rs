pub mod api;
pub mod system;

use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use tiny_http::{Header, Method, Response, Server};
use nifs_core::NifsPool;

use crate::system::{
    discover_system_disks, DedupeJobManager, MountManager, RebalanceJobManager, RecoverJobManager,
    ScanJobManager, ScrubJobManager, SyncJobManager,
};

const UI_HTML: &str = include_str!("ui.html");

/// Blocking HTTP server serving the embedded NIFS dashboard, JSON REST API,
/// system disk discovery, background cancellable scanner, and live WinFsp mounting.
pub fn serve_web(db_path: PathBuf, bind_addr: &str) -> io::Result<()> {
    let server = Server::http(bind_addr).map_err(|e| {
        io::Error::new(io::ErrorKind::Other, format!("failed to bind {bind_addr}: {e}"))
    })?;
    let mounts = Arc::new(MountManager::new());
    let scans = Arc::new(ScanJobManager::new());
    let syncs = Arc::new(SyncJobManager::new());
    syncs.load_persisted_pause(&db_path);
    let recovers = Arc::new(RecoverJobManager::new());
    let scrubs = Arc::new(ScrubJobManager::new());
    let dedupes = Arc::new(DedupeJobManager::new());
    let rebalances = Arc::new(RebalanceJobManager::new());

    // Refresh live \\.\PhysicalDriveN mappings on startup in background (handles reboot/hot-plug renumbering)
    let db_startup = db_path.clone();
    thread::spawn(move || {
        let _ = crate::system::refresh_all_disk_device_paths(&db_startup);
    });
    crate::system::ensure_temp_poller_started();
    crate::system::ensure_smart_poller_started(db_path.clone());
    let auto_sync_stop = Arc::new(AtomicBool::new(false));
    crate::system::spawn_auto_sync_scheduler(
        db_path.clone(),
        Arc::clone(&mounts),
        Arc::clone(&syncs),
        Arc::clone(&scans),
        Arc::clone(&scrubs),
        Arc::clone(&recovers),
        Arc::clone(&auto_sync_stop),
    );

    println!("NIFS Web Dashboard running at http://{bind_addr}");
    println!("Press Ctrl+C to stop (any drives mounted from the Web UI will cleanly unmount).");

    for request in server.incoming_requests() {
        let db_c = db_path.clone();
        let mounts_c = Arc::clone(&mounts);
        let scans_c = Arc::clone(&scans);
        let syncs_c = Arc::clone(&syncs);
        let recovers_c = Arc::clone(&recovers);
        let scrubs_c = Arc::clone(&scrubs);
        let dedupes_c = Arc::clone(&dedupes);
        let rebalances_c = Arc::clone(&rebalances);
        thread::spawn(move || {
            dispatch_request(
                &db_c,
                &mounts_c,
                &scans_c,
                &syncs_c,
                &recovers_c,
                &scrubs_c,
                &dedupes_c,
                &rebalances_c,
                request,
            );
        });
    }
    mounts.unmount_all();
    Ok(())
}

/// Non-blocking handle used for embedding the web UI alongside `nifs mount` or in tests.
pub struct WebServerHandle {
    pub addr: String,
    stop: Arc<AtomicBool>,
    syncs: Arc<SyncJobManager>,
    scans: Arc<ScanJobManager>,
    recovers: Arc<RecoverJobManager>,
    scrubs: Arc<ScrubJobManager>,
    dedupes: Arc<DedupeJobManager>,
    rebalances: Arc<RebalanceJobManager>,
    handle: Option<JoinHandle<()>>,
}

impl WebServerHandle {
    pub fn spawn(db_path: PathBuf, bind_addr: &str) -> io::Result<Self> {
        Self::spawn_with_mounts(db_path, bind_addr, Arc::new(MountManager::new()))
    }

    /// Spawns the embedded Web UI sharing a caller-owned `MountManager` (so `nifs service run`
    /// and `nifs mount` expose their live mounted `Z:` drive to the Web UI for live write-scheme
    /// switching, O(1) live deltas, and idle-aware background scans/scrubs).
    pub fn spawn_with_mounts(
        db_path: PathBuf,
        bind_addr: &str,
        mounts: Arc<MountManager>,
    ) -> io::Result<Self> {
        let server = Server::http(bind_addr).map_err(|e| {
            io::Error::new(io::ErrorKind::Other, format!("failed to bind {bind_addr}: {e}"))
        })?;
        let actual_addr = server
            .server_addr()
            .to_ip()
            .map(|a| a.to_string())
            .unwrap_or_else(|| bind_addr.to_string());

        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let scans = Arc::new(ScanJobManager::new());
        let syncs = Arc::new(SyncJobManager::new());
    syncs.load_persisted_pause(&db_path);
        let recovers = Arc::new(RecoverJobManager::new());
        let scrubs = Arc::new(ScrubJobManager::new());
        let dedupes = Arc::new(DedupeJobManager::new());
        let rebalances = Arc::new(RebalanceJobManager::new());

        let db_startup = db_path.clone();
        thread::spawn(move || {
            let _ = crate::system::refresh_all_disk_device_paths(&db_startup);
        });
        crate::system::ensure_temp_poller_started();
        crate::system::ensure_smart_poller_started(db_path.clone());
        crate::system::spawn_auto_sync_scheduler(
            db_path.clone(),
            Arc::clone(&mounts),
            Arc::clone(&syncs),
            Arc::clone(&scans),
            Arc::clone(&scrubs),
            Arc::clone(&recovers),
            Arc::clone(&stop),
        );

        let scans_h = Arc::clone(&scans);
        let syncs_h = Arc::clone(&syncs);
        let recovers_h = Arc::clone(&recovers);
        let scrubs_h = Arc::clone(&scrubs);
        let dedupes_h = Arc::clone(&dedupes);
        let rebalances_h = Arc::clone(&rebalances);

        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                if let Ok(Some(req)) = server.recv_timeout(Duration::from_millis(100)) {
                    let db_c = db_path.clone();
                    let mounts_c = Arc::clone(&mounts);
                    let scans_c = Arc::clone(&scans);
                    let syncs_c = Arc::clone(&syncs);
                    let recovers_c = Arc::clone(&recovers);
                    let scrubs_c = Arc::clone(&scrubs);
                    let dedupes_c = Arc::clone(&dedupes);
                    let rebalances_c = Arc::clone(&rebalances);
                    thread::spawn(move || {
                        dispatch_request(
                            &db_c,
                            &mounts_c,
                            &scans_c,
                            &syncs_c,
                            &recovers_c,
                            &scrubs_c,
                            &dedupes_c,
                            &rebalances_c,
                            req,
                        );
                    });
                }
            }
            mounts.unmount_all();
        });

        Ok(Self {
            addr: actual_addr,
            stop,
            syncs: syncs_h,
            scans: scans_h,
            recovers: recovers_h,
            scrubs: scrubs_h,
            dedupes: dedupes_h,
            rebalances: rebalances_h,
            handle: Some(handle),
        })
    }

    pub fn stop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        // Cooperatively cancel any active background jobs so service shutdown is immediate and clean
        let _ = self.syncs.cancel();
        let _ = self.scans.cancel();
        let _ = self.recovers.cancel();
        let _ = self.scrubs.cancel();
        let _ = self.dedupes.cancel();
        let _ = self.rebalances.cancel();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for WebServerHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

const CLACKS_OVERHEAD: &str = "GNU Terry Pratchett, Patrick Stewart, Sally Andre, Charlie Andre";

fn clacks_header() -> Header {
    Header::from_bytes(&b"X-Clacks-Overhead"[..], CLACKS_OVERHEAD.as_bytes()).unwrap()
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(v) = u8::from_str_radix(hex, 16) {
                    out.push(v);
                    i += 3;
                    continue;
                }
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

fn dispatch_request(
    db_path: &PathBuf,
    mounts: &Arc<MountManager>,
    scans: &ScanJobManager,
    syncs: &SyncJobManager,
    recovers: &RecoverJobManager,
    scrubs: &ScrubJobManager,
    dedupes: &DedupeJobManager,
    rebalances: &RebalanceJobManager,
    mut request: tiny_http::Request,
) {
    let raw_url = request.url().to_string();
    let mut parts = raw_url.splitn(2, '?');
    let url = parts.next().unwrap_or("/").to_string();
    let query = parts.next().unwrap_or("");
    let method = request.method().clone();
    let clacks = clacks_header();

    match (method, url.as_str()) {
        (Method::Get, "/") | (Method::Get, "/index.html") => {
            let hdr =
                Header::from_bytes(&b"Content-Type"[..], &b"text/html; charset=utf-8"[..]).unwrap();
            let _ = request.respond(Response::from_string(UI_HTML).with_header(hdr).with_header(clacks));
        }
        (Method::Get, "/api/state") => {
            let hdr = Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..]).unwrap();
            match api::build_state(db_path, mounts, scans, syncs, recovers, scrubs, dedupes, rebalances) {
                Ok(st) => {
                    let json = serde_json::to_string(&st).unwrap_or_else(|_| "{}".into());
                    let _ = request.respond(Response::from_string(json).with_header(hdr).with_header(clacks));
                }
                Err(e) => {
                    let err =
                        serde_json::to_string(&api::ActionResult { ok: false, message: e }).unwrap();
                    let _ = request.respond(
                        Response::from_string(err)
                            .with_status_code(500)
                            .with_header(hdr)
                            .with_header(clacks),
                    );
                }
            }
        }
        (Method::Get, "/api/disks/details") => {
            let hdr = Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..]).unwrap();
            let name = query
                .split('&')
                .find_map(|kv| kv.strip_prefix("name="))
                .unwrap_or("")
                .replace("%20", " ");
            match api::build_disk_details(db_path, &name) {
                Ok(det) => {
                    let json = serde_json::to_string(&det).unwrap_or_else(|_| "{}".into());
                    let _ = request.respond(Response::from_string(json).with_header(hdr).with_header(clacks));
                }
                Err(e) => {
                    let err =
                        serde_json::to_string(&api::ActionResult { ok: false, message: e }).unwrap();
                    let _ = request.respond(
                        Response::from_string(err)
                            .with_status_code(400)
                            .with_header(hdr)
                            .with_header(clacks),
                    );
                }
            }
        }
        (Method::Get, "/api/mounts/custom-config/export") => {
            let hdr = Header::from_bytes(&b"Content-Type"[..], &b"text/plain; charset=utf-8"[..]).unwrap();
            let mp = query
                .split('&')
                .find_map(|kv| kv.strip_prefix("mount_point="))
                .unwrap_or("")
                .replace("%20", " ")
                .replace("%3A", ":")
                .replace("%3a", ":")
                .replace("%5C", "\\")
                .replace("%5c", "\\")
                .replace("%2F", "/")
                .replace("%2f", "/");
            match mounts.get_custom_map_text(&mp) {
                Some(text) => {
                    let safe_name: String = mp
                        .chars()
                        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
                        .collect();
                    let disp = Header::from_bytes(
                        &b"Content-Disposition"[..],
                        format!("attachment; filename=\"nifs-{safe_name}.nifsmap\"").as_bytes(),
                    )
                    .unwrap();
                    let _ = request.respond(Response::from_string(text).with_header(hdr).with_header(disp).with_header(clacks));
                }
                None => {
                    let _ = request.respond(
                        Response::from_string(format!("No custom volume config found for mount '{mp}'"))
                            .with_status_code(404)
                            .with_header(hdr)
                            .with_header(clacks),
                    );
                }
            }
        }
        (Method::Get, "/api/logs/export") => {
            let hdr = Header::from_bytes(&b"Content-Type"[..], &b"text/plain; charset=utf-8"[..]).unwrap();
            let disp = Header::from_bytes(
                &b"Content-Disposition"[..],
                &b"attachment; filename=\"nifs-events.log\""[..],
            )
            .unwrap();
            match api::export_logs_text(db_path) {
                Ok(text) => {
                    let _ = request.respond(Response::from_string(text).with_header(hdr).with_header(disp).with_header(clacks));
                }
                Err(e) => {
                    let _ = request.respond(Response::from_string(e).with_status_code(500).with_header(hdr).with_header(clacks));
                }
            }
        }
        (Method::Get, "/api/fs/browse") => {
            let hdr = Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..]).unwrap();
            let mut req_path = String::new();
            let mut mode = "dir".to_string();
            for kv in query.split('&') {
                if let Some(v) = kv.strip_prefix("path=") {
                    req_path = percent_decode(v);
                } else if let Some(v) = kv.strip_prefix("mode=") {
                    mode = percent_decode(v);
                }
            }
            let include_files = mode.eq_ignore_ascii_case("file");
            match api::browse_server_fs(db_path, &req_path, include_files) {
                Ok(resp) => {
                    let json = serde_json::to_string(&resp).unwrap_or_else(|_| "{}".into());
                    let _ = request.respond(Response::from_string(json).with_header(hdr).with_header(clacks));
                }
                Err(e) => {
                    let json = serde_json::json!({ "ok": false, "message": e }).to_string();
                    let _ = request.respond(
                        Response::from_string(json)
                            .with_status_code(400)
                            .with_header(hdr)
                            .with_header(clacks),
                    );
                }
            }
        }
        (Method::Get, "/api/system/disks") => {
            let hdr = Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..]).unwrap();
            let existing: Vec<String> = NifsPool::open(db_path)
                .ok()
                .and_then(|p| p.db().list_disks().ok())
                .unwrap_or_default()
                .into_iter()
                .map(|d| d.mount_path.display().to_string())
                .collect();
            let discovered = discover_system_disks(&existing);
            let json = serde_json::to_string(&discovered).unwrap_or_else(|_| "[]".into());
            let _ = request.respond(Response::from_string(json).with_header(hdr).with_header(clacks));
        }
        (Method::Post, "/api/files/locate") => {
            let mut body = String::new();
            let _ = request.as_reader().read_to_string(&mut body);
            let hdr = Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..]).unwrap();
            let parsed: Result<api::LocateFilesReq, _> = serde_json::from_str(&body);
            match parsed {
                Ok(req) => match api::locate_pool_files(db_path, &req.queries) {
                    Ok(resp) => {
                        let json = serde_json::to_string(&resp).unwrap_or_else(|_| "{}".into());
                        let _ = request.respond(Response::from_string(json).with_header(hdr).with_header(clacks));
                    }
                    Err(e) => {
                        let json = serde_json::json!({ "ok": false, "message": e }).to_string();
                        let _ = request.respond(
                            Response::from_string(json)
                                .with_status_code(400)
                                .with_header(hdr)
                                .with_header(clacks),
                        );
                    }
                },
                Err(e) => {
                    let json = serde_json::json!({ "ok": false, "message": e.to_string() }).to_string();
                    let _ = request.respond(
                        Response::from_string(json)
                            .with_status_code(400)
                            .with_header(hdr)
                            .with_header(clacks),
                    );
                }
            }
        }
        (Method::Post, path) if path.starts_with("/api/") => {
            let mut body = String::new();
            let _ = request.as_reader().read_to_string(&mut body);
            let (code, json) =
                api::handle_post(db_path, mounts, scans, syncs, recovers, scrubs, dedupes, rebalances, path, &body);
            let hdr = Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..]).unwrap();
            let _ = request.respond(
                Response::from_string(json)
                    .with_status_code(code)
                    .with_header(hdr)
                    .with_header(clacks),
            );
        }
        _ => {
            let _ = request.respond(Response::from_string("Not Found").with_status_code(404).with_header(clacks));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    #[test]
    fn web_api_full_lifecycle_init_add_sync_volume_and_state() {
        let root = TempDir::new().unwrap();
        let db = root.path().join("web_test.db");
        let mounts = Arc::new(MountManager::new());
        let scans = ScanJobManager::new();
        let syncs = SyncJobManager::new();
        let recovers = RecoverJobManager::new();
        let scrubs = ScrubJobManager::new();
        let dedupes = DedupeJobManager::new();
        let rebalances = RebalanceJobManager::new();

        // 1. Before init -> initialized == false
        let st0 = api::build_state(&db, &mounts, &scans, &syncs, &recovers, &scrubs, &dedupes, &rebalances).unwrap();
        assert!(!st0.initialized);

        // 2. Init pool via POST /api/init
        let (code, _) = api::handle_post(
            &db,
            &mounts,
            &scans,
            &syncs,
            &recovers,
            &scrubs,
            &dedupes,
            &rebalances,
            "/api/init",
            r#"{"name":"webpool","data_shards":2,"parity_shards":1,"chunk_mib":1,"block_kib":4,"max_fill_pct":92.0}"#,
        );
        assert_eq!(code, 200);

        // 3. Add 3 disks via POST /api/disks/add (2 with existing data)
        for i in 0..3 {
            let dp = root.path().join(format!("disk_{i}"));
            fs::create_dir_all(&dp).unwrap();
            if i < 2 {
                fs::write(dp.join(format!("movie_{i}.mkv")), vec![42u8; 8192]).unwrap();
            }
            let body = serde_json::json!({
                "name": format!("disk_{i}"),
                "mount_path": dp.to_string_lossy(),
                "data_root_rel": null,
                "mode": "adopt_all",
                "max_fill_pct": 92.0,
                "device_path": null
            })
            .to_string();
            let (c, msg) = api::handle_post(&db, &mounts, &scans, &syncs, &recovers, &scrubs, &dedupes, &rebalances, "/api/disks/add", &body);
            assert_eq!(c, 200, "add disk failed: {msg}");
        }

        // Verify data_bytes is IMMEDIATELY non-zero even BEFORE first Sync!
        let st_pre = api::build_state(&db, &mounts, &scans, &syncs, &recovers, &scrubs, &dedupes, &rebalances).unwrap();
        assert_eq!(st_pre.pool.as_ref().unwrap().data_bytes, 16384);
        assert_eq!(st_pre.disks[0].unsynced_files, 1);

        // 4. Sync via POST /api/actions/sync (runs in background with live progress)
        let (c, msg) = api::handle_post(&db, &mounts, &scans, &syncs, &recovers, &scrubs, &dedupes, &rebalances, "/api/actions/sync", "{}");
        assert_eq!(c, 200, "sync failed: {msg}");
        for _ in 0..200 {
            if !syncs.is_running() {
                break;
            }
            thread::sleep(Duration::from_millis(25));
        }
        assert!(!syncs.is_running(), "background sync did not complete in time");
        let sp = syncs.progress().unwrap();
        assert!(sp.last_error.is_none(), "sync error: {:?}", sp.last_error);

        // 5. Create a Virtual Volume via POST /api/volumes/create
        let (c, msg) = api::handle_post(
            &db,
            &mounts,
            &scans,
            &syncs,
            &recovers,
            &scrubs,
            &dedupes,
            &rebalances,
            "/api/volumes/create",
            r#"{"name":"backups","subdir_prefix":"_vol/backups","quota_gib":100,"read_only":false,"placement_policy":"MOST_FREE"}"#,
        );
        assert_eq!(c, 200, "create volume failed: {msg}");

        // 6. Inspect full state JSON
        let st = api::build_state(&db, &mounts, &scans, &syncs, &recovers, &scrubs, &dedupes, &rebalances).unwrap();
        assert!(st.initialized);
        let pool = st.pool.unwrap();
        assert_eq!(pool.name, "webpool");
        assert_eq!(pool.clean_stripes, 1);
        assert!(pool.data_bytes > 0);
        assert!(pool.parity_bytes > 0);
        assert_eq!(st.disks.len(), 3);
        assert_eq!(st.disks[0].unsynced_files, 0);
        assert!(!st.disks[0].missing);
        assert_eq!(st.volumes.len(), 1);
        assert_eq!(st.volumes[0].name, "backups");

        // 7. Pull disk_0 physically -> verify missing=true + CRITICAL alert + Recover into Pool!
        fs::remove_dir_all(root.path().join("disk_0")).unwrap();
        let st_miss = api::build_state(&db, &mounts, &scans, &syncs, &recovers, &scrubs, &dedupes, &rebalances).unwrap();
        assert!(st_miss.disks[0].missing, "removed disk should be flagged missing");
        assert!(
            st_miss.alerts.iter().any(|a| a.severity == "CRITICAL" && a.message.contains("physically missing")),
            "expected CRITICAL missing-disk alert"
        );

        let (c, msg) = api::handle_post(
            &db,
            &mounts,
            &scans,
            &syncs,
            &recovers,
            &scrubs,
            &dedupes,
            &rebalances,
            "/api/disks/recover",
            r#"{"disk_name":"disk_0","into_pool":true}"#,
        );
        assert_eq!(c, 200, "recover into pool failed: {msg}");
        for _ in 0..200 {
            if !recovers.progress().map(|r| r.running).unwrap_or(false) {
                break;
            }
            thread::sleep(Duration::from_millis(25));
        }
        let rp = recovers.progress().unwrap();
        assert!(!rp.running && rp.last_error.is_none(), "recover error: {:?}", rp.last_error);
        assert_eq!(rp.files_restored, 1);
        assert!(
            root.path().join("disk_1").join("movie_0.mkv").exists()
                || root.path().join("disk_2").join("movie_0.mkv").exists(),
            "movie_0.mkv should have been restored directly onto disk_1 or disk_2"
        );
    }

    #[test]
    fn db_backup_and_restore_survives_simultaneous_os_and_pool_disk_loss() {
        let root = TempDir::new().unwrap();
        let db = root.path().join("os_drive").join("nifs.db");
        let mounts = Arc::new(MountManager::new());
        let scans = ScanJobManager::new();
        let syncs = SyncJobManager::new();
        let recovers = RecoverJobManager::new();
        let scrubs = ScrubJobManager::new();
        let dedupes = DedupeJobManager::new();
        let rebalances = RebalanceJobManager::new();

        // 1. Init pool (K=2, P=1 -> default backup copies = P + 1 = 2)
        let (code, _) = api::handle_post(
            &db, &mounts, &scans, &syncs, &recovers, &scrubs, &dedupes, &rebalances,
            "/api/init",
            r#"{"name":"drpool","data_shards":2,"parity_shards":1,"chunk_mib":1,"block_kib":4,"max_fill_pct":92.0}"#,
        );
        assert_eq!(code, 200);
        let st0 = api::build_state(&db, &mounts, &scans, &syncs, &recovers, &scrubs, &dedupes, &rebalances).unwrap();
        assert_eq!(st0.pool.as_ref().unwrap().db_backups.effective_copies, 2);

        // 2. Add 3 disks and sync parity
        let payload = vec![0xABu8; 16384];
        for i in 0..3 {
            let dp = root.path().join(format!("disk_{i}"));
            fs::create_dir_all(&dp).unwrap();
            if i < 2 {
                fs::write(dp.join(format!("important_{i}.bin")), &payload).unwrap();
            }
            let body = serde_json::json!({
                "name": format!("disk_{i}"),
                "mount_path": dp.to_string_lossy(),
                "data_root_rel": null,
                "mode": "adopt_all",
                "max_fill_pct": 92.0,
                "device_path": null
            }).to_string();
            let (c, msg) = api::handle_post(&db, &mounts, &scans, &syncs, &recovers, &scrubs, &dedupes, &rebalances, "/api/disks/add", &body);
            assert_eq!(c, 200, "add disk failed: {msg}");
        }

        // 3. Configure 2 backup destinations outside pool dirs & run sync (auto-updates backups!)
        let bak1 = root.path().join("bak_copy_1");
        let bak2 = root.path().join("bak_copy_2");
        let cfg_body = serde_json::json!({
            "copy_count": 2,
            "paths": [bak1.to_string_lossy(), bak2.to_string_lossy()],
            "include_block_hashes": false
        }).to_string();
        let (c, msg) = api::handle_post(&db, &mounts, &scans, &syncs, &recovers, &scrubs, &dedupes, &rebalances, "/api/db-backups/config", &cfg_body);
        assert_eq!(c, 200, "backup config failed: {msg}");

        let (c, msg) = api::handle_post(&db, &mounts, &scans, &syncs, &recovers, &scrubs, &dedupes, &rebalances, "/api/actions/sync", "{}");
        assert_eq!(c, 200, "sync failed: {msg}");
        for _ in 0..200 {
            if !syncs.is_running() { break; }
            thread::sleep(Duration::from_millis(25));
        }
        assert!(bak1.join("nifs-backup.db").exists(), "post-sync backup copy 1 missing");
        assert!(bak2.join("nifs-backup.db").exists(), "post-sync backup copy 2 missing");

        // 4. SIMULATE CATASTROPHE: lose OS drive (nifs.db) AND pool disk_0 simultaneously!
        fs::remove_dir_all(root.path().join("os_drive")).unwrap();
        fs::remove_dir_all(root.path().join("disk_0")).unwrap();

        // 5. Fresh OS install: restore from bak2/nifs-backup.db into a brand-new nifs.db
        let fresh_db = root.path().join("new_os_drive").join("nifs.db");
        let restore_body = serde_json::json!({
            "backup_path": bak2.join("nifs-backup.db").to_string_lossy()
        }).to_string();
        let (c, msg) = api::handle_post(&fresh_db, &mounts, &scans, &syncs, &recovers, &scrubs, &dedupes, &rebalances, "/api/db-backups/restore", &restore_body);
        assert_eq!(c, 200, "restore failed: {msg}");

        // 6. Recover lost disk_0 from parity using the restored compact backup DB!
        let (c, msg) = api::handle_post(
            &fresh_db, &mounts, &scans, &syncs, &recovers, &scrubs, &dedupes, &rebalances,
            "/api/disks/recover",
            r#"{"disk_name":"disk_0","into_pool":true}"#,
        );
        assert_eq!(c, 200, "recover failed: {msg}");
        for _ in 0..200 {
            if !recovers.progress().map(|r| r.running).unwrap_or(false) { break; }
            thread::sleep(Duration::from_millis(25));
        }
        let rp = recovers.progress().unwrap();
        assert!(!rp.running && rp.last_error.is_none(), "recover error: {:?}", rp.last_error);
        assert_eq!(rp.files_restored, 1);
        let recovered_path = if root.path().join("disk_1").join("important_0.bin").exists() {
            root.path().join("disk_1").join("important_0.bin")
        } else {
            root.path().join("disk_2").join("important_0.bin")
        };
        assert_eq!(fs::read(recovered_path).unwrap(), payload);
    }
}
