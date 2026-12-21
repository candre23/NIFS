#![cfg(target_os = "linux")]

use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fuser::{
    BackgroundSession, FileAttr, FileType, Filesystem, MountOption, ReplyAttr, ReplyCreate,
    ReplyData, ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite,
    Request, TimeOrNow,
};

use crate::journal::DirtyOp;
use crate::router::PoolVfs;

const TTL: Duration = Duration::from_secs(1);

struct InodeTable {
    next_ino: u64,
    ino_to_path: HashMap<u64, String>,
    path_to_ino: HashMap<String, u64>,
}

impl InodeTable {
    fn new() -> Self {
        let mut ino_to_path = HashMap::new();
        let mut path_to_ino = HashMap::new();
        ino_to_path.insert(1, String::new());
        path_to_ino.insert(String::new(), 1);
        Self {
            next_ino: 2,
            ino_to_path,
            path_to_ino,
        }
    }

    fn get_or_insert(&mut self, vpath: &str) -> u64 {
        let norm = vpath.trim_matches('/').to_string();
        if let Some(&ino) = self.path_to_ino.get(&norm) {
            return ino;
        }
        let ino = self.next_ino;
        self.next_ino += 1;
        self.ino_to_path.insert(ino, norm.clone());
        self.path_to_ino.insert(norm, ino);
        ino
    }

    fn get_path(&self, ino: u64) -> Option<String> {
        self.ino_to_path.get(&ino).cloned()
    }

    fn rename_path(&mut self, old: &str, new: &str) {
        let old_n = old.trim_matches('/').to_string();
        let new_n = new.trim_matches('/').to_string();
        if let Some(ino) = self.path_to_ino.remove(&old_n) {
            self.ino_to_path.insert(ino, new_n.clone());
            self.path_to_ino.insert(new_n, ino);
        }
    }
}

struct OpenHandle {
    file: Option<File>,
    real_path: PathBuf,
    vpath: String,
    disk_id: i64,
}

fn io_err_to_errno(err: &io::Error) -> i32 {
    if let Some(code) = err.raw_os_error() {
        return code;
    }
    match err.kind() {
        io::ErrorKind::NotFound => libc::ENOENT,
        io::ErrorKind::PermissionDenied => libc::EACCES,
        io::ErrorKind::AlreadyExists => libc::EEXIST,
        io::ErrorKind::InvalidInput => libc::EINVAL,
        _ => libc::EIO,
    }
}

fn join_vpath(parent: &str, name: &str) -> String {
    if parent.is_empty() {
        name.to_string()
    } else {
        format!("{parent}/{name}")
    }
}

fn make_attr(ino: u64, is_dir: bool, size: u64, modified: Option<SystemTime>, ro: bool) -> FileAttr {
    let ts = modified.unwrap_or(UNIX_EPOCH);
    let perm = if is_dir {
        if ro { 0o555 } else { 0o755 }
    } else if ro {
        0o444
    } else {
        0o644
    };
    let uid = unsafe { libc::geteuid() };
    let gid = unsafe { libc::getegid() };
    FileAttr {
        ino,
        size: if is_dir { 0 } else { size },
        blocks: (size + 511) / 512,
        atime: ts,
        mtime: ts,
        ctime: ts,
        crtime: ts,
        kind: if is_dir {
            FileType::Directory
        } else {
            FileType::RegularFile
        },
        perm,
        nlink: if is_dir { 2 } else { 1 },
        uid,
        gid,
        rdev: 0,
        blksize: 4096,
        flags: 0,
    }
}

pub struct FuseAdapter {
    vfs: Arc<PoolVfs>,
    inodes: Mutex<InodeTable>,
    handles: Mutex<HashMap<u64, Mutex<OpenHandle>>>,
    next_fh: AtomicU64,
}

impl FuseAdapter {
    pub fn new(vfs: Arc<PoolVfs>) -> Self {
        Self {
            vfs,
            inodes: Mutex::new(InodeTable::new()),
            handles: Mutex::new(HashMap::new()),
            next_fh: AtomicU64::new(1),
        }
    }

    fn stat_attr(&self, ino: u64, vpath: &str) -> Result<FileAttr, i32> {
        let st = self.vfs.stat(vpath).map_err(|e| io_err_to_errno(&e))?;
        Ok(make_attr(
            ino,
            st.is_dir,
            st.size_bytes,
            st.modified,
            self.vfs.volume().read_only,
        ))
    }
}

impl Filesystem for FuseAdapter {
    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        let Some(parent_path) = self.inodes.lock().ok().and_then(|t| t.get_path(parent)) else {
            reply.error(libc::ENOENT);
            return;
        };
        let child = join_vpath(&parent_path, &name.to_string_lossy());
        match self.vfs.stat(&child) {
            Ok(st) => {
                let ino = self.inodes.lock().unwrap().get_or_insert(&child);
                let attr = make_attr(
                    ino,
                    st.is_dir,
                    st.size_bytes,
                    st.modified,
                    self.vfs.volume().read_only,
                );
                reply.entry(&TTL, &attr, 0);
            }
            Err(e) => reply.error(io_err_to_errno(&e)),
        }
    }

    fn getattr(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyAttr) {
        let Some(vpath) = self.inodes.lock().ok().and_then(|t| t.get_path(ino)) else {
            reply.error(libc::ENOENT);
            return;
        };
        match self.stat_attr(ino, &vpath) {
            Ok(attr) => reply.attr(&TTL, &attr),
            Err(errno) => reply.error(errno),
        }
    }

    fn setattr(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _mode: Option<u32>,
        _uid: Option<u32>,
        _gid: Option<u32>,
        size: Option<u64>,
        _atime: Option<TimeOrNow>,
        _mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        fh: Option<u64>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        if self.vfs.volume().read_only {
            reply.error(libc::EROFS);
            return;
        }
        let Some(vpath) = self.inodes.lock().ok().and_then(|t| t.get_path(ino)) else {
            reply.error(libc::ENOENT);
            return;
        };

        if let Some(new_size) = size {
            if let Some(fh_id) = fh {
                let guard = self.handles.lock().unwrap();
                if let Some(h_mtx) = guard.get(&fh_id) {
                    let mut h = h_mtx.lock().unwrap();
                    let cur_len = h
                        .file
                        .as_ref()
                        .and_then(|f| f.metadata().ok())
                        .map(|m| m.len())
                        .unwrap_or(0);
                    if cur_len == 0 && new_size > 0 && !self.vfs.disk_has_data_headroom(h.disk_id, new_size) {
                        h.file.take();
                        let old_p = h.real_path.clone();
                        match self.vfs.relocate_empty_file(&h.vpath, &old_p, new_size) {
                            Ok((new_did, new_p)) => {
                                if let Ok(nf) = OpenOptions::new().read(true).write(true).open(&new_p) {
                                    h.disk_id = new_did;
                                    h.real_path = new_p;
                                    h.file = Some(nf);
                                }
                            }
                            Err(e) => {
                                reply.error(io_err_to_errno(&e));
                                return;
                            }
                        }
                    }
                    if let Some(ref f) = h.file {
                        if let Err(e) = f.set_len(new_size) {
                            reply.error(io_err_to_errno(&e));
                            return;
                        }
                    }
                }
            } else if let Ok(st) = self.vfs.stat(&vpath) {
                if let Ok(f) = OpenOptions::new().write(true).open(&st.real_path) {
                    if let Err(e) = f.set_len(new_size) {
                        reply.error(io_err_to_errno(&e));
                        return;
                    }
                }
            }
        }

        match self.stat_attr(ino, &vpath) {
            Ok(attr) => reply.attr(&TTL, &attr),
            Err(errno) => reply.error(errno),
        }
    }

    fn readdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        offset: i64,
        mut reply: ReplyDirectory,
    ) {
        let Some(vpath) = self.inodes.lock().ok().and_then(|t| t.get_path(ino)) else {
            reply.error(libc::ENOENT);
            return;
        };
        let entries = match self.vfs.read_dir(&vpath) {
            Ok(e) => e,
            Err(e) => {
                reply.error(io_err_to_errno(&e));
                return;
            }
        };

        let mut all: Vec<(u64, FileType, String)> = Vec::with_capacity(entries.len() + 2);
        all.push((ino, FileType::Directory, ".".to_string()));
        all.push((1, FileType::Directory, "..".to_string()));
        {
            let mut tbl = self.inodes.lock().unwrap();
            for e in entries {
                let child = join_vpath(&vpath, &e.name);
                let c_ino = tbl.get_or_insert(&child);
                let kind = if e.is_dir {
                    FileType::Directory
                } else {
                    FileType::RegularFile
                };
                all.push((c_ino, kind, e.name));
            }
        }

        for (idx, (e_ino, kind, name)) in all.into_iter().enumerate().skip(offset as usize) {
            if reply.add(e_ino, (idx + 1) as i64, kind, &name) {
                break;
            }
        }
        reply.ok();
    }

    fn open(&mut self, _req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        let Some(vpath) = self.inodes.lock().ok().and_then(|t| t.get_path(ino)) else {
            reply.error(libc::ENOENT);
            return;
        };
        let want_write = (flags & (libc::O_WRONLY | libc::O_RDWR)) != 0;
        if want_write && self.vfs.volume().read_only {
            reply.error(libc::EROFS);
            return;
        }
        let st = match self.vfs.stat(&vpath) {
            Ok(s) => s,
            Err(e) => {
                reply.error(io_err_to_errno(&e));
                return;
            }
        };
        let mut opts = OpenOptions::new();
        opts.read(true);
        if want_write && !self.vfs.volume().read_only {
            opts.write(true);
        }
        let f = match opts.open(&st.real_path) {
            Ok(f) => f,
            Err(e) => {
                reply.error(io_err_to_errno(&e));
                return;
            }
        };
        let fh = self.next_fh.fetch_add(1, Ordering::SeqCst);
        self.handles.lock().unwrap().insert(
            fh,
            Mutex::new(OpenHandle {
                file: Some(f),
                real_path: st.real_path,
                vpath,
                disk_id: st.disk_id,
            }),
        );
        reply.opened(fh, 0);
    }

    fn create(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        flags: i32,
        reply: ReplyCreate,
    ) {
        if self.vfs.volume().read_only {
            reply.error(libc::EROFS);
            return;
        }
        let Some(parent_path) = self.inodes.lock().ok().and_then(|t| t.get_path(parent)) else {
            reply.error(libc::ENOENT);
            return;
        };
        let child = join_vpath(&parent_path, &name.to_string_lossy());
        if (flags & libc::O_EXCL) != 0 && self.vfs.stat(&child).is_ok() {
            reply.error(libc::EEXIST);
            return;
        }
        let (disk_id, real_path) = match self.vfs.create_empty_file_with_hint(&child, 0) {
            Ok(res) => res,
            Err(e) => {
                reply.error(io_err_to_errno(&e));
                return;
            }
        };
        let f = match OpenOptions::new().read(true).write(true).open(&real_path) {
            Ok(f) => f,
            Err(e) => {
                reply.error(io_err_to_errno(&e));
                return;
            }
        };
        let ino = self.inodes.lock().unwrap().get_or_insert(&child);
        let fh = self.next_fh.fetch_add(1, Ordering::SeqCst);
        self.handles.lock().unwrap().insert(
            fh,
            Mutex::new(OpenHandle {
                file: Some(f),
                real_path,
                vpath: child,
                disk_id,
            }),
        );
        let attr = make_attr(ino, false, 0, Some(SystemTime::now()), false);
        reply.created(&TTL, &attr, 0, fh, 0);
    }

    fn read(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyData,
    ) {
        let guard = self.handles.lock().unwrap();
        let Some(h_mtx) = guard.get(&fh) else {
            reply.error(libc::EBADF);
            return;
        };
        let mut h = h_mtx.lock().unwrap();
        let disk_id = h.disk_id;
        let Some(ref mut f) = h.file else {
            reply.error(libc::EBADF);
            return;
        };
        if let Err(e) = f.seek(SeekFrom::Start(offset.max(0) as u64)) {
            reply.error(io_err_to_errno(&e));
            return;
        }
        let mut buf = vec![0u8; size as usize];
        match f.read(&mut buf) {
            Ok(n) => {
                buf.truncate(n);
                drop(h);
                drop(guard);
                self.vfs.journal().record_read(disk_id);
                reply.data(&buf);
            }
            Err(e) => reply.error(io_err_to_errno(&e)),
        }
    }

    fn write(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        offset: i64,
        data: &[u8],
        _write_flags: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyWrite,
    ) {
        if self.vfs.volume().read_only {
            reply.error(libc::EROFS);
            return;
        }
        let guard = self.handles.lock().unwrap();
        let Some(h_mtx) = guard.get(&fh) else {
            reply.error(libc::EBADF);
            return;
        };
        let mut h = h_mtx.lock().unwrap();
        let disk_id = h.disk_id;
        let vpath = h.vpath.clone();
        let Some(ref mut f) = h.file else {
            reply.error(libc::EBADF);
            return;
        };
        if let Err(e) = f.seek(SeekFrom::Start(offset.max(0) as u64)) {
            reply.error(io_err_to_errno(&e));
            return;
        }
        match f.write_all(data) {
            Ok(()) => {
                drop(h);
                drop(guard);
                self.vfs.journal().record_with_bytes(
                    disk_id,
                    vpath.trim_start_matches('/'),
                    DirtyOp::Write,
                    data.len() as u64,
                );
                reply.written(data.len() as u32);
            }
            Err(e) => reply.error(io_err_to_errno(&e)),
        }
    }

    fn release(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        _flags: i32,
        _lock_owner: Option<u64>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        self.handles.lock().unwrap().remove(&fh);
        reply.ok();
    }

    fn mkdir(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        reply: ReplyEntry,
    ) {
        if self.vfs.volume().read_only {
            reply.error(libc::EROFS);
            return;
        }
        let Some(parent_path) = self.inodes.lock().ok().and_then(|t| t.get_path(parent)) else {
            reply.error(libc::ENOENT);
            return;
        };
        let child = join_vpath(&parent_path, &name.to_string_lossy());
        if let Err(e) = self.vfs.mkdir(&child) {
            reply.error(io_err_to_errno(&e));
            return;
        }
        let ino = self.inodes.lock().unwrap().get_or_insert(&child);
        let attr = make_attr(ino, true, 0, Some(SystemTime::now()), false);
        reply.entry(&TTL, &attr, 0);
    }

    fn unlink(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        if self.vfs.volume().read_only {
            reply.error(libc::EROFS);
            return;
        }
        let Some(parent_path) = self.inodes.lock().ok().and_then(|t| t.get_path(parent)) else {
            reply.error(libc::ENOENT);
            return;
        };
        let child = join_vpath(&parent_path, &name.to_string_lossy());
        match self.vfs.remove_file(&child) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(io_err_to_errno(&e)),
        }
    }

    fn rmdir(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        if self.vfs.volume().read_only {
            reply.error(libc::EROFS);
            return;
        }
        let Some(parent_path) = self.inodes.lock().ok().and_then(|t| t.get_path(parent)) else {
            reply.error(libc::ENOENT);
            return;
        };
        let child = join_vpath(&parent_path, &name.to_string_lossy());
        match self.vfs.read_dir(&child) {
            Ok(entries) if !entries.is_empty() => {
                reply.error(libc::ENOTEMPTY);
                return;
            }
            _ => {}
        }
        match self.vfs.stat(&child) {
            Ok(st) => match fs::remove_dir(&st.real_path) {
                Ok(()) => reply.ok(),
                Err(e) => reply.error(io_err_to_errno(&e)),
            },
            Err(e) => reply.error(io_err_to_errno(&e)),
        }
    }

    fn rename(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        _flags: u32,
        reply: ReplyEmpty,
    ) {
        if self.vfs.volume().read_only {
            reply.error(libc::EROFS);
            return;
        }
        let (old_p, new_p) = {
            let tbl = self.inodes.lock().unwrap();
            let Some(p1) = tbl.get_path(parent) else {
                reply.error(libc::ENOENT);
                return;
            };
            let Some(p2) = tbl.get_path(newparent) else {
                reply.error(libc::ENOENT);
                return;
            };
            (
                join_vpath(&p1, &name.to_string_lossy()),
                join_vpath(&p2, &newname.to_string_lossy()),
            )
        };
        match self.vfs.rename(&old_p, &new_p) {
            Ok(()) => {
                self.inodes.lock().unwrap().rename_path(&old_p, &new_p);
                reply.ok();
            }
            Err(e) => reply.error(io_err_to_errno(&e)),
        }
    }

    fn statfs(&mut self, _req: &Request<'_>, _ino: u64, reply: ReplyStatfs) {
        match self.vfs.stat_volume() {
            Ok(sp) => {
                let bsize = 4096u64;
                let blocks = sp.total_bytes / bsize;
                let bfree = sp.free_bytes / bsize;
                reply.statfs(blocks, bfree, bfree, 1_000_000, 1_000_000, bsize as u32, 255, bsize as u32);
            }
            Err(e) => reply.error(io_err_to_errno(&e)),
        }
    }
}

/// Active mounted Linux FUSE3 volume handle. Dropping it cleanly unmounts the directory.
pub struct FuseMount {
    session: Option<BackgroundSession>,
}

impl FuseMount {
    /// Mounts `vfs` onto a Linux directory (e.g. `/mnt/nifs`). Creates the directory if needed.
    pub fn mount(vfs: Arc<PoolVfs>, mount_point: &str) -> io::Result<Self> {
        let mp = Path::new(mount_point);
        if !mp.exists() {
            if let Err(e) = fs::create_dir_all(mp) {
                if e.kind() == io::ErrorKind::PermissionDenied {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "Cannot create mount directory '{mount_point}': permission denied. \
                             Either run `sudo mkdir -p {mount_point} && sudo chown $USER:$USER {mount_point}`, \
                             mount inside your home directory (e.g. ~/nifs), or run NIFS with sudo / systemd."
                        ),
                    ));
                }
                return Err(io::Error::new(
                    e.kind(),
                    format!("Failed to create mount directory '{mount_point}': {e}"),
                ));
            }
        }
        let is_ro = vfs.volume().read_only;
        let mut opts = vec![
            MountOption::FSName("nifs".to_string()),
            MountOption::Subtype("nifs".to_string()),
            MountOption::DefaultPermissions,
        ];
        if is_ro {
            opts.push(MountOption::RO);
        }
        // Try AllowOther first (required for Plex/Docker/SMB on Linux when user_allow_other is enabled)
        let mut opts_allow = opts.clone();
        opts_allow.push(MountOption::AllowOther);
        opts_allow.push(MountOption::AutoUnmount);

        let adapter = FuseAdapter::new(Arc::clone(&vfs));
        let session = match fuser::spawn_mount2(adapter, mp, &opts_allow) {
            Ok(s) => s,
            Err(allow_err) => {
                let adapter2 = FuseAdapter::new(vfs);
                fuser::spawn_mount2(adapter2, mp, &opts).map_err(|e| {
                    io::Error::new(
                        e.kind(),
                        format!(
                            "FUSE mount on '{mount_point}' failed: {e} (allow_other attempt: {allow_err}). \
                             Ensure fuse3 is installed, '{mount_point}' is empty and writable by your user, and /dev/fuse is accessible."
                        ),
                    )
                })?
            }
        };
        Ok(Self {
            session: Some(session),
        })
    }

    pub fn unmount(&mut self) {
        if let Some(s) = self.session.take() {
            drop(s);
        }
    }
}

impl Drop for FuseMount {
    fn drop(&mut self) {
        self.unmount();
    }
}
