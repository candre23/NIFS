# NIFS Isn't a File System

**NIFS** is a free, cross-platform **disk pooling, distributed snapshot-parity, and disk health monitoring** tool written in Rust.

Drop any mix of drives into one pool, mount it as a single drive letter or folder, and protect it against simultaneous drive failures — **without reformatting your disks, splitting your files, or dedicating your biggest drives solely to parity**. Everything runs from one lightweight binary with a built-in Web Dashboard.

---

## Features

- **Mix any drives, keep your files whole:** Works over existing NTFS, ext4, XFS, or Btrfs drives with zero reformatting. Every file stays intact and directly readable on its underlying drive even if NIFS isn't installed.
- **No dedicated parity drive — any `P` from `0` to `16`:** Parity is stored in movable chunks distributed across the pool, so you can mix 3 TB, 8 TB, and 16 TB drives without wasting your largest drives. Start with `P = 0` (pooling only) or expand/shrink redundancy later with zero wasted recalculation.
- **Zero-copy adoption & zero-recalc maintenance:** Adopt existing StableBit DrivePool (`PoolPart.*`) folders or plain drives in-place. Move folders, rename files, rebalance drives, or drain a failing disk without recalculating parity.
- **Set-and-forget automation:** Flexible auto-sync schedules (including write-threshold + daily catch-up), timed Pause/Resume, rolling BLAKE3 bit-rot scrubbing with auto-heal, standby-safe S.M.A.R.T. & temperature monitoring, idle-aware surface scanning, and redundant database backup copies.
- **Virtual & Custom Subset Volumes:** Mount the whole pool, carve out quota-capped virtual drives, or mount custom folder-subset views (with exclusions and live hot-reload) — see [MANUAL.md](MANUAL.md) for full details.
- **All-in-one embedded Web Dashboard:** 100% prowser-based pool configuration and management.
- **Configurable Alerting:** Receive alerts and updates via email or webhook (Discord, slack, etc).

---

<img width="1341" height="901" alt="Screenshot 2026-12-08 162816" src="https://github.com/user-attachments/assets/592cdb4f-b4f2-457e-b511-cbfce2f53130" />

<img width="1264" height="975" alt="Screenshot 2026-12-10 095720" src="https://github.com/user-attachments/assets/79405477-f80b-44e7-88c3-94af7680632c" />


---
## Why NIFS?

| | **NIFS** | **DrivePool + SnapRAID** | **Unraid** | **ZFS (RAIDZ)** |
| :--- | :--- | :--- | :--- | :--- |
| **Platform** | Windows & Linux | Windows only (DrivePool) + separate CLI tool | Dedicated Linux OS (USB boot) | Linux / BSD / TrueNAS |
| **License & Cost** | Free & public domain | Paid (DrivePool + Scanner) + free CLI | Paid subscription / license | Free & open source |
| **Mix arbitrary drive sizes?** | Yes — add 1 drive of any size anytime | Yes, but parity drives must be ≥ largest data drive | Yes, but parity drives must be ≥ largest data drive | Rigid vdev geometry; awkward to expand |
| **Dedicated parity drives required?** | **No** — parity is distributed in movable chunks | Yes (1–6 dedicated largest drives) | Yes (1–2 dedicated largest drives) | N/A (striped across vdev) |
| **Max simultaneous drive failures** | Up to **16** (`P = 0..16`), changeable anytime | Up to 6 | Up to 2 | Up to 3 per vdev (RAIDZ3) |
| **Files readable if pool exceeds failure limit?** | **Yes** — whole native files on every surviving disk | Yes | Yes | **No** — entire vdev is lost |
| **Rebalance / move folders without parity recalc?** | **Yes** — zero recalc | No (SnapRAID must recompute moved data) | Real-time parity writes on every move | N/A (block-level) |
| **RAM usage on large pools** | Very low (~50–150 MB) | High (SnapRAID holds full content map in RAM) | Low | High (ARC + scrub memory) |
| **Built-in Web UI, health & alerts** | Yes | Separate apps + manual scripts | Yes | Yes (via TrueNAS) |

**When to choose ZFS instead:** NIFS is built for media libraries, archives, and bulk home-server storage. If you need real-time block-level protection for high-IOPS databases or VM disks, ZFS is the better tool.

**When to choose Windows Storage Spaces instead:** When you hate yourself and you hate your data even more.

---

## Quick Start

### Windows
1. Install **[WinFsp (Core)](https://winfsp.dev/rel/)** (required for mounting) and **[smartmontools](https://www.smartmontools.org/)** (recommended for S.M.A.R.T.):
   ```powershell
   winget install WinFsp.WinFsp
   winget install smartmontools.smartmontools
   ```
2. Launch the Web UI to set up your pool in the browser:
   ```powershell
   .\nifs.exe web --db C:\nifs\nifs.db --port 8080
   ```
   Open `http://localhost:8080`.
3. **Or install as an auto-start Windows Service** (recommended for servers, Plex, and SMB — run in an **Administrator PowerShell**):
   ```powershell
   C:\nifs\nifs.exe --db C:\nifs\nifs.db init --name main -k 16 -p 2
   C:\nifs\nifs.exe --db C:\nifs\nifs.db add-disk Disk1 C:\array\Disk1
   C:\nifs\nifs.exe --db C:\nifs\nifs.db service install Z: --web-port 8080
   Start-Service NIFS
   ```

### Linux (Ubuntu / Debian)
1. Install runtime prerequisites:
   ```bash
   sudo apt update && sudo apt install -y fuse3 smartmontools
   ```
   *(Optional: uncomment `user_allow_other` in `/etc/fuse.conf` so Docker/Plex/SMB can access FUSE mounts.)*
2. Launch the Web UI or install as a `systemd` service:
   ```bash
   ./nifs web --db /var/lib/nifs/nifs.db --port 8080
   # Or install as a systemd service:
   sudo ./nifs --db /var/lib/nifs/nifs.db init --name main -k 16 -p 2
   sudo ./nifs --db /var/lib/nifs/nifs.db add-disk Disk1 /mnt/disk1
   sudo ./nifs --db /var/lib/nifs/nifs.db service install /mnt/nifs --web-port 8080
   sudo systemctl start nifs
   ```

---

## Documentation

- **[MANUAL.md](MANUAL.md)** — Complete user & reference manual: every Web UI tab and setting, parity/stripe math (`K`, `P`, chunks, reserves), write schemes, auto-sync schedules, custom `.nifsmap` volume configs, full CLI reference, disaster recovery, and tuning.
- **[DESIGN.md](DESIGN.md)** — Technical architecture overview.

---

## Building From Source

```bash
# Linux (Ubuntu / Debian)
sudo apt install -y build-essential pkg-config libfuse3-dev fuse3 smartmontools
cargo test --workspace
cargo build --release --bin nifs
```

```powershell
# Windows (Rust x86_64-pc-windows-msvc + WinFsp Core & Developer + VS Build Tools w/ Clang)
$env:LIBCLANG_PATH = 'C:\Program Files\Microsoft Visual Studio\2022\Community\VC\Tools\Llvm\x64\bin'
cargo test --workspace
cargo build --release --bin nifs
```

---

## Project status

Software is considered feature-complete and reasonably well tested (on my system only) on windows.  It runs on linux, but has not been thoroughly tested.  Minor tweaks and improvements will be made as I find things that need them.  PRs welcome.

### Will you add feature XYZ?

You can ask.  But unless it's something I would find personally useful, probably not.

---

## AI \& Safety Disclaimer

The code and documentation included in this project is primarily vibeslop. The human writing this sentence in particular can barely code and doesn't really understand how any of this works. It Works On My Machine and hasn't caused my genitals to explode, but your mileage may vary. I make absolutely no guarantee as to the safety or security of the contents of this project. Use at your own risk. Or don't.

---

## License

NIFS is released into the public domain under the [Unlicense](https://github.com/candre23/GenBrowser/blob/main/LICENSE).   

Copyleft 2026 ★ No Rights Reserved
