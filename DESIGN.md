# NIFS (NIFS Isn't a File System) — Architecture Overview

> **Version:** v0.2  
> **Target Platforms:** Windows 10/11+, Linux (FUSE3)  
> **Primary Language:** Rust  

---

## 1. Vision & Design Goals

NIFS is a free, public-domain, cross-platform **disk pooling, distributed snapshot-parity, and disk health monitoring** engine designed for large, heterogeneous collections of spinning disks (from a handful of drives to 30–100+ drive arrays). It combines whole-file disk pooling (like StableBit DrivePool / mergerfs) with erasure-coded snapshot parity (like SnapRAID), while eliminating dedicated largest-drive parity bottlenecks, multi-gigabyte RAM scaling walls, and full-array parity recalculations during rebalancing.

### Core Goals
1. **Whole-file, filesystem-independent storage:** Every underlying disk remains formatted in its native filesystem (NTFS, ext4, XFS, Btrfs, etc.) with complete, unmodified files. Even if a catastrophic failure exceeds the parity threshold $P$, every file on surviving disks remains 100% readable without NIFS installed.
2. **Arbitrary disk sizes, no dedicated parity disk:** Parity is broken into movable chunks (`.poolpar`, default 32 GiB) distributed across the pool so every byte of every disk is usable regardless of mixed drive sizes.
3. **Configurable global redundancy ($P = 0..16$):** Survive *any* $P$ simultaneous disk failures across the entire pool, set $P = 0$ for pure pooling + health monitoring, or adjust $P$ up or down later without recalculating existing parity.
4. **Zero-recalc rebalancing & safe disk removal:** Move parity chunks or whole data chunks between disks to balance utilization or evacuate a failing/removed disk without recalculating parity.
5. **Constant, low RAM footprint:** Runtime memory stays small regardless of total pool capacity (backed by SQLite WAL on local storage rather than holding the entire block map in RAM).
6. **Flexible automated snapshots & pause/resume:** Track dirty files in real time via the pooling layer and sync via inactivity, write-threshold + daily catch-up, daily schedule, fixed interval, or manual control — with timed or indefinite pause/resume.
7. **Bit-rot protection (scrubbing) & S.M.A.R.T. awareness:** Rolling BLAKE3 block verification with auto-heal from parity, plus standby-safe `smartctl` health/temperature polling and idle-aware surface scanning.
8. **Zero-copy in-place migration:** Adopt existing `PoolPart.<guid>` or plain directory trees without moving data.

### Non-Goals
* **Not real-time RAID / block storage:** Optimized for append-heavy / WORM workloads (media, archives, backups). In-place modification of a synced file before the next snapshot carries the standard snapshot-parity window.
* **Not a VM / database high-IOPS store:** User-space VFS (WinFsp/FUSE3) easily saturates HDDs for sequential media workloads, but is not intended for low-latency random 4K I/O.

---

## 2. Crate Architecture

NIFS is organized as a 4-crate Rust workspace:

```text
+-------------------------------------------------------------------+
|  nifs-cli (CLI + Windows Service / systemd runner)                |
|  nifs-web (embedded HTTP/JSON API + offline-first Web UI)         |
+---------------------------------+---------------------------------+
                                  |
+----------------+----------------+---------------+-----------------+
|          nifs-vfs               |            nifs-core            |
|  - WinFsp (Windows)             |  - Optimal Stripe Allocator     |
|  - FUSE3 (Linux)                |  - SIMD Reed-Solomon GF(2^8)    |
|  - Virtual & Custom Volumes     |  - BLAKE3 Scrubber & Dedupe     |
|  - Live Write-Scheme Routing    |  - Zero-Recalc Rebalancer       |
|  - Real-Time Dirty Journal      |  - Standby-Safe SMART & Scanner |
|                                 |  - SQLite WAL + Compact Backups |
|                                 |  - Auto-Sync & Notifications    |
+----------------+----------------+---------------+-----------------+
                 |                                |
+----------------v--------------------------------v-----------------+
|  Native Disks (NTFS / ext4 / XFS / Btrfs)                         |
|  - Whole user files (e.g., PoolPart.<guid>\ or disk root)         |
|  - Parity chunks (.nifs-parity\stripe_<id>_p<n>.poolpar)          |
|  - Disk identity (.nifs-disk.json) & DB backups                   |
+-------------------------------------------------------------------+
```

---

## 3. On-Disk Layout & Data Model

### 3.1 Disk Identity & Folder Structure
Drive letters and mount points can change across reboots or OS migrations. Every member disk is identified by a stable UUID stored in a small marker file at the disk root:

```text
C:\array\Disk1\   (or /mnt/disk1/)
├── .nifs-disk.json              # Disk UUID, pool UUID, data root path
├── .nifs-parity\
│   ├── stripe_000001_p1.poolpar # Parity chunk (up to chunk_size, default 32 GiB)
│   ├── stripe_000017_p2.poolpar
│   └── ...
├── .nifs-meta\                  # Optional fallback recovery DB copies
└── PoolPart.<guid>\ (or root)   # Native, untouched user files
```

### 3.2 Logical Data Chunks
A **Data Chunk** is a *virtual* fixed-capacity container (default **32 GiB**, configurable per pool) that resides on a single physical disk.
* User files on that disk are **never split, wrapped, or modified** on disk.
* The metadata DB assigns each file (aligned to `block_size`, default **1 MiB**) a logical byte offset `[offset, offset + aligned_len)` inside a Data Chunk on that same disk.
* **Oversized files (> chunk size):** A file larger than 32 GiB remains **one whole file on disk**, while its logical byte range spans consecutive Data Chunks on that same disk (placed in *different* stripes so disk-uniqueness is preserved).

### 3.3 Stripes & Parity Chunks (`.poolpar`)
A **Stripe** binds up to $K$ Data Chunks and $P$ Parity Chunks together:
* **Width:** Configurable $K$ (default `16`, automatically clamped to `active_disks - P` on smaller pools) and redundancy $P$ (`0..16`).
* **The Uniqueness Invariant:** All $K + P$ chunks in a stripe **must** reside on $K + P$ **distinct physical disks**.
* **Coding Math:** Systematic Reed-Solomon over $GF(2^8)$ using SIMD acceleration (`reed-solomon-simd`).
* **Pre-allocated staging writes:** Parity updates write to a `.tmp` staging file with `set_len` pre-allocation, retry-with-reopen resilience on transient HBA/OS errors, and atomic rename on commit.

### 3.4 Metadata Database (SQLite WAL) & Disaster-Recovery Backups
Stored on local SSD/NVMe for fast queries and low RAM.
* **Compact Recovery Backups:** After every completed sync, NIFS sequentially writes `P + 1` (configurable `0..16`) standalone recovery DB copies to user-selected directories (or fallback `.nifs-meta/`). By default, backups omit the multi-GB `block_hashes` table (which is only needed for bit-rot scrubbing, not full-disk reconstruction) so each backup is fast and small; users can optionally include `block_hashes` for full-DB backups.
* **One-click Restore:** If the OS drive and one or more pool drives fail simultaneously, any backup copy can be restored directly in the Web UI to immediately recover the lost pool drives from parity.

---

## 4. Core Operations & Algorithms

### 4.1 Optimal Stripe Allocation & Coalescing
* **Most-Remaining-Chunks-First Coalescing:** Dirty stripes are repacked across disks using LPT/McNaughton scheduling to achieve the exact theoretical minimum stripe count $\max(\max_d \text{chunks}_d, \lceil \text{total\_chunks} / K \rceil)$ on mixed-size arrays.
* **Two-Tier Parity Placement & Space Reservation:** Parity chunks are placed on eligible active disks with the most free space (preferring disks below `max_fill_pct`, with an overflow tier if needed), and the VFS enforces per-disk parity reserves so data writes never starve parity headroom.

### 4.2 Incremental Sync, Pause/Resume & Live-File Resilience
* **Dirty tracking:** VFS writes/renames/deletes update an in-memory dirty journal and cumulative written-bytes counter; sync also reconciles disk metadata (`size`, `mtime`) so direct disk changes are picked up cleanly.
* **Auto-Sync Modes:**
  * `INACTIVITY` — sync after `N` write-idle minutes.
  * `THRESHOLD_OR_DAILY` — sync once `X` GiB has been written since the last sync (waiting 5 minutes of write-idle so active transfers finish first), or run a daily catch-up at local `HH:MM` if smaller writes occurred.
  * `DAILY` — sync once daily at local `HH:MM` if writes occurred.
  * `INTERVAL` — sync every `H:M` after the previous sync completes if writes occurred.
  * `MANUAL` — sync only on explicit request.
* **Timed / Indefinite Pause:** Active syncs pause cleanly after the current 1 MiB block; scheduled auto-syncs wait until the pause timer expires or the user clicks **Resume Sync**.
* **Live-File Mid-Sync Deferral:** If a file is deleted, replaced, or exclusively locked while a stripe is being computed, NIFS logs a warning and defers only that stripe (leaving it `DIRTY` for the next sync) rather than aborting the entire sync.

### 4.3 Zero-Recalc Rebalancing & Safe Disk Removal
* **Moving a Parity Chunk:** Copy `.poolpar` to a valid target disk not in the stripe, verify BLAKE3 hash, atomically update SQLite, delete source. (**0 parity math.**)
* **Moving a Data Chunk (or multi-chunk file group):** Copy all whole files in the chunk group to a valid target disk, verify BLAKE3 hashes, atomically update SQLite, delete sources. Logical offsets are unchanged so all `.poolpar` files remain 100% valid.
* **Safe Disk Drain:** Marks disk `DRAINING`, evacuates all data and parity chunks using zero-recalc moves, and retires the disk.

### 4.4 Scrubbing, Bit-Rot Auto-Heal & Duplicate Cleaner
* **Rolling Scrub:** Selects stripes oldest-scrubbed first up to a configurable daily percentage, verifies BLAKE3 block hashes, and automatically repairs corrupt parity or data blocks from surviving shards.
* **Duplicate File Cleaner:** Scans for identical relative paths across multiple pool disks and removes byte-for-byte BLAKE3-verified duplicates while never touching conflicting files.

### 4.5 Standby-Safe Health Monitoring & Heavy-I/O Guard
* Background `TempPoller` and `SMARTPoller` check power state before probing so sleeping HDDs are not woken unnecessarily.
* A shared `HeavyIoGuard` automatically pauses background S.M.A.R.T. and temperature polling while Sync, Scrub, or Recovery jobs are active, preventing HBA bus contention.

---

## 5. Multiplatform VFS Pooling Layer (`nifs-vfs`)

* **Backends:**
  * **Windows:** **WinFsp** running inside the `NIFS` Windows Service for global/system mount visibility (Plex, SMB shares, background services). Handles are dropped prior to delete/rename to avoid `STATUS_DELETE_PENDING` conflicts during rapid same-name file replacements.
  * **Linux:** **FUSE3** (`fuser`) with `systemd` service support.
* **Virtual Volumes & Custom Subset Volumes:** Expose the full pool, quota-capped subdirectory volumes, or plain-text `.nifsmap` custom folder-subset volumes (with include aliases and `!`/`exclude` rules) with live hot-reload.
* **Write Placement Policies (Live-Switchable):** *Most Free Space*, *Lowest Fill %*, *Round Robin*, or *Chunk-Batched (Minimize Sync)* (writes one full chunk on the disk with the most free space before rotating, balancing drives while minimizing dirty parity stripes). All policies treat `max_fill_pct` as a two-tier soft ceiling (avoiding disks above `max_fill_pct` while any other disk has room, with emergency overflow when all disks exceed it) while strictly enforcing parity headroom reserves.
* **Cross-Disk Rename Semantics:** Renames within the pool stay on the same physical disk (`O(1)` native rename, zero copy) whenever possible.
* **Exclusions:** `.nifs-parity`, `.nifs-meta`, `.nifs-disk.json`, and `snapraid.*` are hidden from the virtual pool view.
