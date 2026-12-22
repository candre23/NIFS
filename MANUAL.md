# NIFS User & Reference Manual

This manual covers every setting, Web UI control, CLI command, custom volume configuration, and the underlying parity math in **NIFS (NIFS Isn't a File System)**.

---

## Table of Contents

1. [Core Concepts & Parity Math](#1-core-concepts--parity-math)
2. [Web Dashboard Reference](#2-web-dashboard-reference)
   - [Overview Tab](#21-overview-tab)
   - [Disks & Health Tab](#22-disks--health-tab)
   - [Maintenance Tab](#23-maintenance-tab)
   - [Volumes Tab](#24-volumes-tab)
   - [Settings Tab](#25-settings-tab)
   - [Events & Alerts Tab](#26-events--alerts-tab)
3. [Virtual Volumes & Custom Subset Volumes (`.nifsmap`)](#3-virtual-volumes--custom-subset-volumes-nifsmap)
4. [Complete CLI Reference](#4-complete-cli-reference)
5. [Running as a Service (Windows & Linux)](#5-running-as-a-service-windows--linux)
6. [Migration & Disaster Recovery](#6-migration--disaster-recovery)
7. [Troubleshooting & Tuning](#7-troubleshooting--tuning)

---

## 1. Core Concepts & Parity Math

### 1.1 Whole-File Storage & Disk Layout
NIFS never formats your drives or splits files across disks. Every member disk keeps its native filesystem (NTFS, ext4, XFS, Btrfs) and stores:

```text
C:\array\Disk1\   (or /mnt/disk1/)
├── .nifs-disk.json              # Stable disk UUID & pool identity
├── .nifs-parity\
│   ├── stripe_000001_p1.poolpar # Movable parity chunk (up to chunk_size)
│   └── ...
├── .nifs-meta\                  # Fallback recovery DB copies (when custom paths aren't set)
└── PoolPart.<guid>\ or NIFSData\ or root   # Untouched user files
```

### 1.2 Chunks, Stripes, `K`, and `P`
- **Data Chunk (`chunk_size`, default `32 GiB`):** A virtual container on a single physical disk. Whole files are assigned logical byte offsets inside a Data Chunk (packed at 4 KiB alignment so small files don't waste space). Files larger than `32 GiB` remain one whole file on disk while spanning consecutive Data Chunks on that same disk (placed in different stripes).
- **Stripe (`K` data + `P` parity):** Binds up to `K` Data Chunks and `P` Parity Chunks (`.poolpar`) across `K + P` **distinct physical disks** using SIMD Cauchy Reed-Solomon over $GF(2^8)$.
- **Effective `K` Scaling:** `K` defaults to `16`. On smaller pools where `active_disks < K + P`, NIFS automatically scales the effective stripe width down to `effective_K = min(K, active_disks - P)` and naturally widens stripes as you add more drives. For 30+ drive arrays, `K = 20` to `24` offers lower parity overhead (~9–10% at `P = 2`) while keeping recovery reads manageable.
- **Redundancy `P` (`0..16`):**
  - `P = 0`: Pure disk pooling + health monitoring (no `.poolpar` files).
  - `P = 1..16`: Survive any `P` simultaneous disk failures.
  - Because Cauchy matrices are extensible, increasing `P` only computes the new `.poolpar` chunks, and decreasing `P` simply deletes the extra `.poolpar` chunks — zero wasted recalculation.
- **Hash Block Size (`block_size`, default `1 MiB`):** Each 1 MiB block of every data and parity chunk is hashed with BLAKE3 and stored in the SQLite `block_hashes` table for bit-rot detection and auto-heal during scrubs.

### 1.3 Optimal Stripe Coalescing
During allocation, NIFS packs dirty stripes using **Most-Remaining-Chunks-First** (LPT/McNaughton) scheduling to achieve the exact theoretical minimum number of stripes on mixed-size arrays:

$$\text{stripes}_{\min} = \max\left(\max_{d} \text{chunks}_d,\; \left\lceil \frac{\text{total\_chunks}}{K} \right\rceil\right)$$

When creating a new Data Chunk during incremental syncs, NIFS prefers attaching it to an **already-`DIRTY`** open stripe first (filling it to `K`), and only if none exists does it pick the **narrowest** open `CLEAN` stripe — minimizing how many stripes need recomputation.

### 1.4 Parity Space Reservation & Two-Tier `max_fill_pct`
- **Parity Reserve:** Every active disk reserves its proportional share of parity space (`P / (effective_K + P)`), dynamically scaled down across the pool whenever other disks already hold excess parity, plus a mixed-size floor (`P × largest_disk_usable`) so a single large drive never starves the pool. No write scheme can ever consume reserved parity headroom.
- **Two-Tier `max_fill_pct` (default `92%`):**
  - **Tier 1 (Preferred):** All write schemes prefer disks **below** `max_fill_pct` (minus parity reserve). As long as *any* active disk has room below `max_fill_pct`, drives above `max_fill_pct` are never written to.
  - **Tier 2 (Emergency Overflow):** Only when *every* active disk in the pool is above `max_fill_pct` do writes spill into the remaining `100% − max_fill_pct` emergency headroom (still strictly protecting parity reserve).
  - Both Windows `Z:` / Linux `df` and the Web UI report all genuinely writable space (`available_bytes − parity_reserve`).

---

## 2. Web Dashboard Reference

Launch with `nifs web --db <path> --port 8080` (or embedded in `nifs service install --web-port 8080`). All folder/file browse buttons use an in-browser **Server File & Folder Browser** (with Drives, Pool Disks quick-jump buttons, and `+ New Folder`) that works over LAN, headless Linux, and Windows Session 0 services.

### 2.1 Overview Tab
- **Pool Summary Cards:** Total raw capacity, protected data, parity used, parity reserve, available free space, stripe counts (`CLEAN` / `DIRTY` / `SYNCING`), and active alerts.
- **Whole-Pool Utilization Bar:** Visual breakdown of Data, Parity Used, Parity Reserve, Non-Pool/Other data, and Available Free space.
- **Active Job Banners:** Live cancellable progress bars for Sync, Recovery, Dedupe, and Rebalance appear in the global header (while truly background **Rolling Scrub** and **Surface Scan** progress banners appear exclusively on the **Maintenance** tab), displaying percentage, stripes/files, **10-sample rolling throughput + ETA** alongside whole-run average speed.
- **Drive & Folder Mounting Bar:**
  - **Add Mount (left):** Choose `default` (whole pool), a named Virtual Volume, or `Custom Volume (config file)...`, pick a drive letter or empty folder mount point, optionally toggle **Read-Only**, and click **Mount**.
  - **Active Mounts & Write Scheme (Live) (right):** Lists all mounted drives/folders with Unmount (and Reload/Export for custom volumes), plus a live **Write Scheme** switcher that takes effect immediately without unmounting:
    - **Most Free Space (`MOST_FREE`):** Routes each new file to the Tier-1 disk with the largest free space in bytes.
    - **Lowest Fill % (`LOWEST_FILL`):** Routes each new file to the Tier-1 disk with the lowest utilization percentage (balances fill % across mixed drive sizes).
    - **Round Robin (`ROUND_ROBIN`):** Rotates each new file across eligible Tier-1 disks.
    - **Chunk-Batched (`CHUNK_BATCH`):** Picks the Tier-1 disk with the most free space and keeps writing to that **same disk** until one full chunk (`chunk_size`, e.g., `32 GiB`) has been written, then rotates to whichever disk now has the most free space. Balances capacity across drives while keeping batches of downloads inside fewer parity stripes.

### 2.2 Disks & Health Tab
- **Add Disk:** Auto-discovers mounted volumes on the host (including Windows folder-mounted volumes like `C:\array\Disk1`). Supports adopting existing `PoolPart.*` folders, adopting all files in a root folder, or isolating new pool data inside `NIFSData\`.
- **Disk Table:** Shows mount path, physical device (`\\.\PhysicalDriveN` or `/dev/sdX`), state (`ACTIVE`, `DRAINING`, `OFFLINE`, `RETIRED`), utilization bar (Data + Parity + Free), data/parity chunk counts (`D / P`), live unsynced file/byte badges, live standby-safe temperature, S.M.A.R.T. health badge, 30-day scrub coverage, and quick actions (**Details**, **Drain**, **Detach**).
- **Disk Details Modal:** Displays raw S.M.A.R.T. attribute table, temperature, device path mapping, and 30-day scrub/surface scan history.

### 2.3 Maintenance Tab
- **Disk Health & 30-Day Scrub Coverage Table:**
  - Displays each disk's 30-day BLAKE3 scrub coverage, **Days Since Surface Scan** (showing **`In Progress (X%)`** whenever a scan has started on that disk — even while paused — until it reaches 100%), standby-safe live temperature, S.M.A.R.T. health + sector counters (`r:` reallocated, `p:` pending, `b:` surface bad), Power-On Time, and live **I/O State** (`Idle`, `Busy (Deferred)`, `Surface Scan`, `Scrubbing`, or `Disconnected`).
- **Background Maintenance Schedule & Idle Policy Card:**
  - **Surface Scan Freq (days):** Target interval between full raw-surface read scans of each spinning HDD (default `30` days; SSDs skip routine surface scans unless forced).
  - **Max Simultaneous Scans:** Maximum number of HDDs surface-scanned concurrently (default `2`, up to `8`).
  - **SMART Check Freq (hrs):** Interval between standby-safe background S.M.A.R.T. polls (default `4` hours; pauses automatically during heavy I/O).
  - **Daily Scrub Quota (%):** Percentage of `CLEAN` stripes verified per daily rolling BLAKE3 scrub (default `3.5%` → full pool ~every 30 days).
  - **Disk Idle Wait (min):** Minutes of zero read/write activity required before background scrubs or surface scans start or resume on a disk (default `5` min).
  - **HDD Idle Spin-Down:** `Off (OS Managed)`, `30 minutes`, `1 hour`, `2 hours`, or `4 hours`. When enabled, NIFS puts idle HDDs (skipping SSDs and never firing during heavy I/O) into standby via `smartctl -n standby -s standby,now`, staggered 2 seconds apart, and automatically wakes sleeping HDDs **one-by-one (1.5s stagger)** before parity syncs and scrubs.
- **Parity Sync Card:**
  - **Sync Now:** Scans disks with bounded concurrency (up to 4 concurrent walks and 4 read threads for SAS2/HBA stability), detects zero-recalc same-disk moves/renames, allocates new/modified files, computes only dirty block ranges (or full stripes atomically when needed) with SIMD Reed-Solomon, and refreshes DB backups.
  - **In-Place Block-Diff Sync (Modified Files):** When an existing large file (≥ 4 blocks, e.g., ≥ 4 MiB) is edited in place — such as `mkvpropedit` updating headers or appending `.nfo`/artwork attachments — NIFS runs a read-only BLAKE3 block-diff pass against its stored `block_hashes` (without holding the SQLite write lock). Every unchanged 1 MiB block stays right in its original stripe with zero chunk fragmentation, only the modified blocks are marked dirty, and any appended bytes at EOF are allocated as a tiny new tail extent. Shrinks truncate only the affected tail blocks, and `mtime`-only touches with 0 changed bytes are marked `CLEAN` immediately with zero parity work.
  - **Pause Sync & Duration Dropdown:** Choose `30 min`, `1 hr`, `3 hr`, `6 hr`, `12 hr`, `24 hr`, or `Until manually resumed`. Pauses an active sync cleanly after the current 1 MiB block and blocks scheduled auto-syncs and auto-scrubs until the timer expires or you click **Resume Sync**. The pause state is persisted in SQLite so service restarts and server reboots never silently un-pause syncs.
  - **Live-File Mid-Sync Deferral:** If a user or app deletes, renames, or exclusively locks a file mid-sync, NIFS logs a `WARN` and defers only that single stripe (leaving it `DIRTY` for the next sync) instead of aborting the run.
  - **Reset Parity:** Deletes all `.poolpar` files and clears stripe metadata without touching user files or pool settings.
- **Rolling Scrub Card:** Runs oldest-scrubbed `CLEAN` stripes first (automatically every 24h when idle, syncs are not paused, and no dirty stripes or unsynced live writes exist — or manually via **Scrub Now**), verifying BLAKE3 hashes with bulk-loaded hash tables and cached file handles, pausing mid-stripe (checked every 64 stripe blocks) whenever any disk in the active stripe receives foreground reads/writes, supporting instant cancel, and optionally auto-healing corrupt blocks.
  - **Safe Scrubbing on Dirty Pools:** Before verifying or auto-healing any 1 MiB block, scrub checks every overlapping file's live presence, `size`, and `mtime` against the last-synced index. Any block overlapping a file that was legitimately modified or deleted since the last sync is safely skipped — never counted as bit-rot and never overwritten with stale parity. Only genuine silent bit-rot (same `size` and `mtime`, mismatched BLAKE3 hash) is ever eligible for auto-heal.
- **Resumable Multi-Disk Surface Scanner Card:**
  - Runs up to `Max Simultaneous Scans` HDDs in parallel (both scheduled when idle and via **Run Scan Now**), persisting checkpoints every 256 MiB and immediately on any pause, yield, or cancel.
  - **Partial-First Priority:** Always resumes partially-complete disks (highest `%` first) before starting any new overdue disk.
  - **Pool-Wide Pause vs. Single-Disk Yield:** Whole-pool operations (parity sync, rolling scrub, disk recovery) pause all active surface scans in place — logging the exact activity that triggered the pause — and automatically resume them from their saved checkpoints once finished. Single-disk read/write activity saves that disk's checkpoint, logs the pause, and immediately switches that worker to the next idle disk.
  - **Bad-Sector Alerting & Clickable Health Warning Acknowledgement:** Finding unreadable sectors during a surface scan logs a `WARN`/`ERROR` event and fires an alert (`WARNING` for a single stable sector, `CRITICAL` for 2+ or increasing bad sectors — triggering Discord/Webhook/Email notifications). Clicking an **`At Risk`** / **`Warning`** (or **`Healthy (Ack)`**) health badge on **Overview** or **Maintenance** opens a modal explaining why the disk was flagged, listing all previously acknowledged warnings with dates and sector counters (`r:/p:/o:/b:`) so deterioration is unmistakable, and letting you **Acknowledge / Ignore** the current warning while automatically re-flagging the disk if any counter later increases.
- **Disk Recovery Card:** Reconstruct a failed or physically missing disk (up to `P` simultaneous losses) either **Directly into Pool** (writes recovered files onto remaining healthy pool drives and auto-retires the failed disk to prevent duplicates) or into an **External Folder**.
- **Auto-Sync Schedule Card:**
  - **On Inactivity (`INACTIVITY`):** Syncs after `N` write-idle minutes (default `15`).
  - **Every X GiB Written or Daily (`THRESHOLD_OR_DAILY`):** Syncs once cumulative writes since the last sync reach `X` GiB (default `20 GiB`) **and** writes stay idle for **5 minutes** (so active multi-file transfers finish first), **or** runs a daily catch-up at local `HH:MM` (default `03:00`) if smaller writes occurred.
  - **Daily (`DAILY`):** Syncs once per day at local `HH:MM` if writes occurred.
  - **Time Increment (`INTERVAL`):** Syncs every `H:M` after the previous sync finishes if writes occurred.
  - **Manual Only (`MANUAL`):** Disables automatic syncs.
  - *All modes skip completely if 0 writes occurred since the last sync.*
- **Database Backup Copies Card:**
  - Automatically maintains `P + 1` (configurable `0`–`16`) standalone backup copies after every sync that updates parity or file paths.
  - **Compact Recovery Mode (default):** Omits the multi-GB `block_hashes` table (not needed for full-disk recovery) so backups are fast and small. Check **Include `block_hashes` (Full DB)** if you also want scrub history preserved in backups.
  - **Backup Now** and **Restore from Backup** (one-click disaster recovery).
- **Duplicate File Cleaner Card:** Scans for identical relative paths on 2+ disks, verifies byte-for-byte with BLAKE3, and removes exact duplicates using your chosen keeper rule (*Disk with Most Free Space*, *Newest Modified File*, or *Prefer a Specific Disk*). Conflicting files (same path, different content) are never deleted.
- **Zero-Recalc Rebalancer Card:** Rebalance chunks across drives within a target fill-spread % with zero parity recalculation.
- **Locate File on Physical Disk Card:** Paste one or more pool paths (drive letter, UNC share path, or filename — one per line) to instantly see which physical disk(s), absolute path(s), and parity stripe(s) hold them, along with a per-disk summary count.

### 2.4 Volumes Tab
Create, list, resize quotas, and mount/unmount named **Virtual Volumes** (each with an optional subdirectory prefix, optional GiB quota, read-only toggle, and placement policy). Resizing a quota is instant with zero data movement.

### 2.5 Settings Tab
- **Pool Settings:** Pool name, target `K` (data shards), redundancy `P` (`0..16`), `max_fill_pct` ceiling, exclude patterns, and **About NIFS** (version, Unlicense info, GitHub link).
- **Outbound Alert Notifications:** Configure **HTTP Webhook** (Discord, Slack, ntfy, Gotify, Home Assistant), **SMTP Email** (including email-to-SMS gateways), or a **Custom Script/Command Hook**, with a **Send Test Alert** button. Critical events (missing disks, S.M.A.R.T. failures, sync/scrub/recovery failures) automatically dispatch alerts.

### 2.6 Events & Alerts Tab
Unified chronological timeline of system alerts, syncs (including moved/deferred counts), DB backups, scrubs, recoveries, scans, mounts, and disk state changes — with level/category filters, configurable rollover limit, **Export Log**, and **Clear**.

---

## 3. Virtual Volumes & Custom Subset Volumes (`.nifsmap`)

In addition to mounting the whole pool (`default`) or a subdirectory Virtual Volume, you can mount a **Custom Subset Volume** defined by a plain-text `.nifsmap` (or `.txt` / `.conf`) file.

### Syntax Rules
- Blank lines and lines starting with `#` or `//` are comments.
- **Include with custom top-level alias:** `Alias = Pool/Relative/Path`
- **Include using folder's own name:** `Pool/Relative/Path`
- **Exclude a subfolder (and everything inside it):** `!Pool/Relative/Path` or `exclude Pool/Relative/Path`
- Paths use forward slashes (`/`) or backslashes (`\`) relative to the pool root.

### Example (`media.nifsmap`)
```text
# Top-level virtual folders mapped from anywhere in the pool
Movies = Vault/Videos/Movies
4K Movies = Vault/Videos/Movies-4K
TV = Vault/Videos/TV (current)
Completed TV = Vault/Videos/TV (completed)

# Omit "Alias =" to expose as "Photos" at the virtual root
Backups/2026/Photos

# Exclude specific subfolders from the virtual view
!Vault/Videos/TV (current)/WorkInProgress
exclude Backups/2026/Photos/Private
```

### Mounting & Live Hot-Reload
1. In **Overview → Drive & Folder Mounting**, select **Custom Volume (config file)...** in the Volume dropdown.
2. Click **Browse...** to select your `.nifsmap` file.
3. Choose a drive letter (e.g., `M:`) or an empty folder (e.g., `C:\mounts\media` or `/mnt/media`) and click **Mount**.
4. After editing the `.nifsmap` file later, click **Reload** next to the active mount to apply changes **live without unmounting**. Click **Export** to download the active map.

---

## 4. Complete CLI Reference

All commands accept the global flag `--db <PATH>` (default: `nifs.db`).

| Command | Arguments & Flags | Description |
| :--- | :--- | :--- |
| `nifs init` | `--name <NAME>` (`default`), `-k/--data-shards <K>` (`16`), `-p/--parity-shards <P>` (`2`), `--chunk-mib <MiB>` (`32768`), `--block-kib <KiB>` (`1024`) | Initialize a new NIFS SQLite database. |
| `nifs add-disk` | `<NAME> <MOUNT_PATH> [--data-root <REL>] [--capacity-gib <GiB>]` | Register a physical disk (auto-detects `PoolPart.*` or `NIFSData` if `--data-root` is omitted). |
| `nifs status` | *(none)* | Print pool summary, disks, and stripe counts. |
| `nifs sync` | *(none)* | Scan for changes/moves, allocate dirty files, and sync `.poolpar` parity. |
| `nifs expand-parity` | `<NEW_P>` | Change global parity redundancy `P` (0..16). |
| `nifs scrub` | `[--heal] [--max-stripes <N>] [--percent <PCT>]` | Verify BLAKE3 block checksums (full or rolling partial) and optionally auto-heal. |
| `nifs recover` | `<DISK_NAME> <DEST_DIR> [--offline <DISK>]...` | Reconstruct all files and parity of a failed disk into `<DEST_DIR>` (repeat `--offline` for multi-disk loss). |
| `nifs move-chunk` | `<CHUNK_ID> <TARGET_DISK>` | Move a single data or parity chunk with zero parity recalculation. |
| `nifs drain` | `<DISK_NAME>` | Evacuate all data & parity chunks off `<DISK_NAME>` (zero recalc; reconstructs unreadable chunks from parity) and mark `RETIRED`. |
| `nifs rebalance` | `[--max-moves <N>]` (`50`), `[--target-spread <PCT>]` (`5.0`) | Automatically rebalance chunks across active disks with zero parity recalculation. |
| `nifs smart` | `<DEVICE> [--auto-drain-disk <DISK_NAME>]` | Query `smartctl --json` for a device; optionally auto-drain on `CRITICAL`. |
| `nifs daemon` | `[--poll-secs <S>]` (`60`), `[--idle-secs <S>]` (`300`), `[--scrub-percent <PCT>]` (`2.0`) | Run standalone headless auto-sync & rolling scrub loop. |
| `nifs volume create` | `<NAME> [--subdir <REL>] [--quota-gib <GiB>] [--read-only] [--policy <MOST_FREE\|LOWEST_FILL\|ROUND_ROBIN\|CHUNK_BATCH>]` | Create a named Virtual Volume. |
| `nifs volume list` | *(none)* | List configured Virtual Volumes. |
| `nifs volume set-quota` | `<NAME> [--quota-gib <GiB>]` | Resize or remove a Virtual Volume's quota instantly. |
| `nifs vfs-ls` | `[--volume <NAME>] [PATH]` (`"/"`) | Inspect merged virtual directory listing. |
| `nifs vfs-stat` | `[--volume <NAME>]` | Show live aggregated space and quota for a volume. |
| `nifs mount` | `<MOUNT_POINT> [--volume <NAME>] [--read-only] [--no-auto-sync] [--write-quiet-secs <S>] [--scrub-percent <PCT>]` | Mount a volume interactively via WinFsp (Windows) or FUSE3 (Linux). |
| `nifs service install` | `<MOUNT_POINT> [--volume <NAME>] [--service-name <NIFS>] [--web-port <8080>] [--write-quiet-secs <300>] [--scrub-percent <2.0>]` | Register auto-start Windows Service or Linux `systemd` unit. |
| `nifs service run` | `<MOUNT_POINT> [--volume <NAME>] [--read-only] [--no-auto-sync] [--service-name <NIFS>] [--web-port <PORT>]` | Service runner entry point (invoked by SCM / `systemd`). |
| `nifs service uninstall` | `[--service-name <NIFS>]` | Stop and unregister the service. |
| `nifs scanner set-device` | `<DISK_NAME> <DEVICE_PATH>` | Map a pool disk to an OS device path (`\\.\PhysicalDriveN` or `/dev/sdX`). |
| `nifs scanner status` | *(none)* | Print S.M.A.R.T. health, temperature, last scan date, and alerts. |
| `nifs scanner scan` | `[--force] [--no-evacuate]` | Run S.M.A.R.T. + 30-day surface scan cycle. |
| `nifs web` | `[--host <127.0.0.1>] [--port <8080>]` | Launch the embedded Web Dashboard (use `--host 0.0.0.0` for LAN access). |

---

## 5. Running as a Service (Windows & Linux)

### Windows Service
- `nifs service install Z: --web-port 8080` registers `NIFS` with `start= auto` and `depend= WinFsp.Launcher`.
- Starts at boot in Session 0 **before user login**, mounting `Z:` globally so Plex, Sonarr, Lidarr, and Windows SMB shares can all access it.
- Manage with `Start-Service NIFS` / `Stop-Service NIFS` (shutdown cooperatively cancels any active sync/scan/scrub cleanly).
- **Plex / \*arr service tip:** If Plex runs as a Windows Service (rather than a user login app), set it to **Automatic (Delayed Start)** or add a dependency (`sc.exe config <ServiceName> depend= NIFS`), and keep Plex's *"Empty trash automatically after every scan"* unchecked.

### Linux `systemd` Service
- `sudo nifs service install /mnt/nifs --web-port 8080` writes `/etc/systemd/system/nifs.service` with `After=local-fs.target network-online.target` and `Restart=on-failure`.
- Manage with `sudo systemctl start|stop|status nifs`.

---

## 6. Migration & Disaster Recovery

### Zero-Copy Migration from StableBit DrivePool
1. Add your existing drives in NIFS (it automatically detects `PoolPart.<guid>` folders).
2. *(Optional)* Mount NIFS **Read-Only** on a spare drive letter while DrivePool stays live to verify everything looks right.
3. Build initial parity (`Sync Now`), stop DrivePool / release it's mount, and mount NIFS Read-Write at the location of your choice. Because `PoolPart.<guid>` stays untouched, rollback takes 30 seconds.

### Simultaneous OS Drive + Pool Disk Failure
1. Install NIFS on your fresh OS drive and open the Web UI (`nifs web --db C:\nifs\nifs.db --port 8080`).
2. Go to **Maintenance → Database Backup Copies → Restore from Backup**, browse to any surviving `nifs-backup.db` copy, and restore it.
3. Go to **Maintenance → Disk Recovery**, select the failed pool drive(s), and click **Recover into Pool** (or to an external folder). NIFS reconstructs every file from your surviving drives + `.poolpar` parity.

### Dying-Disk Drain
If a drive develops bad sectors or critical S.M.A.R.T. errors, click **Drain** in **Disks & Health**. NIFS evacuates all healthy chunks with zero parity recalculation; if any chunk hits a read error on the dying disk, NIFS automatically reconstructs that chunk onto a healthy destination disk from parity instead of hammering the failing drive.

---

## 7. Troubleshooting & Tuning

- **Windows Disk Spin-Down & HBA / SAS Bus Resets (`os error 21` / Event 129):**
  > **Important for Windows SAS2/SAS3 expander arrays (15–36+ SATA drives on one HBA):** Windows's default `Balanced` power plan spins down idle hard disks after **20 minutes**. On distributed-parity pools (where a `K=20, P=2` stripe sync only touches 22 drives at a time, letting the remaining drives spin down), any background probe or multi-disk operation that wakes 10–30 sleeping drives simultaneously over a single SAS expander can trigger spin-up timeouts (`LSI_SAS2i` **Event 129** bus resets), which can wedge an active SATA drive's PHY (`os error 21: The device is not ready`) until the drive sled is physically reseated.
  - **Recommended fix:** Disable Windows's OS-managed disk spin-down timer in an elevated PowerShell:
    ```powershell
    powercfg /change disk-timeout-ac 0
    ```
    Then use NIFS's built-in **HDD Idle Spin-Down** (Maintenance → Background Maintenance Schedule) instead. NIFS puts idle HDDs into standby staggered 2 seconds apart and runs a **1.5-second staggered spin-up** (waking sleeping drives one-by-one) before starting parity syncs or scrubs.
  - **Third-party S.M.A.R.T. pollers:** Aggressive external S.M.A.R.T. tools (such as HWiNFO64) polling the same HBA during heavy array I/O can also cause Event 129 resets. NIFS includes a built-in `HeavyIoGuard` that pauses its own S.M.A.R.T. poller during Sync, Scrub, Scan, and Recovery, plus bounded 4-thread concurrency and 81-second retry backoff.
- **Automated Background Maintenance & Spin-Down:** When the pool is idle for `Disk Idle Wait (min)` with no dirty stripes, NIFS automatically runs its daily rolling BLAKE3 scrub (`Daily Scrub Quota %`, every 24h), runs up to `Max Simultaneous Scans` resumable HDD surface scans (`Surface Scan Freq`, prioritizing partially-complete scans first), and (if configured) spins down idle HDDs via `smartctl -n standby -s standby,now`. Auto-sync always takes priority: surface scans automatically pause in place (preserving checkpoints) and resume once sync completes.
- **Windows SMB Sharing & NTFS Alternate Data Streams:** NIFS exposes unique deterministic 64-bit `FileId`s (`index_number`), clean root directory attributes (never inheriting `HIDDEN|SYSTEM` from DrivePool `PoolPart.*` folders), and native NTFS Alternate Data Stream passthrough (`named_streams(true)` — eliminating Windows Explorer's *"Are you sure you want to copy this file without its properties?"* dialog when moving downloaded files onto the pool).
- **Unified Event Log Export (`nifs-events.log`):** Clicking **Export Log** in the Events tab merges both `event_logs` and `alerts` (including `CRITICAL` sync/disk alerts) chronologically into one downloadable text file.
- **Locked / Deleted Files During Sync (`os error 5` / `STATUS_DELETE_PENDING`):** If a remote SMB client or local app holds an open handle to a file you deleted or replaced, NIFS safely defers only that stripe (`WARN` in Events & Alerts) and catches it automatically on the next sync once the handle closes. On Windows, you can inspect stuck SMB handles with `Get-SmbOpenFile`.
- **Windows Recycle Bin Behavior:** Because WinFsp mounts drive letters via `DefineDosDevice` rather than a PnP Mount Manager volume GUID (the same reason tools like `rclone mount`, `sshfs-win`, and WinFsp's own `memfs` behave this way), Windows Explorer deletes files on a mounted NIFS drive permanently (prompting *"Are you sure you want to permanently delete..."*) rather than routing them into the Recycle Bin. If you want an undo buffer before permanent deletion, move files into a dedicated `_Trash` folder on the pool (instant zero-recalc rename).
- **Minimizing Incremental Sync Time:** NIFS automatically tracks exact dirty 1 MiB block ranges per stripe (`stripe_dirty_ranges`), so deleting, replacing, or appending a small file inside a large stripe only recomputes the affected block range rather than the entire stripe (falling back to a full-stripe atomic pass on crash recovery or when ≥70% of a stripe is dirty). For **in-place modified large files** (such as `mkvpropedit` updating headers and appending `.nfo`/artwork attachments), NIFS runs a BLAKE3 block-diff against stored `block_hashes`, keeps all unchanged 1 MiB blocks in their existing stripe, marks only the changed blocks dirty, and allocates only any appended tail bytes as a tiny new extent. Pair this with **Chunk-Batched (`CHUNK_BATCH`)** as your Write Scheme and **Every X GiB Written or Daily (`THRESHOLD_OR_DAILY`)** as your Auto-Sync Schedule (e.g., `20 GiB` + `03:00`).
