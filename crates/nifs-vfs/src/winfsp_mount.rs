#![cfg(windows)]

use std::ffi::c_void;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::MetadataExt;
use std::os::windows::io::AsRawHandle;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use windows::core::PCWSTR;
use windows::Win32::Foundation::{
    CloseHandle, GetLastError, ERROR_INSUFFICIENT_BUFFER, FILETIME, HANDLE, LUID, NTSTATUS,
    STATUS_ACCESS_DENIED, STATUS_BUFFER_OVERFLOW, STATUS_DIRECTORY_NOT_EMPTY, STATUS_END_OF_FILE,
    STATUS_MEDIA_WRITE_PROTECTED, STATUS_NOT_A_DIRECTORY, STATUS_OBJECT_NAME_COLLISION,
    STATUS_OBJECT_NAME_NOT_FOUND, STATUS_UNSUCCESSFUL,
};
use windows::Win32::Security::{
    AdjustTokenPrivileges, GetFileSecurityW, GetSecurityDescriptorDacl,
    GetSecurityDescriptorGroup, GetSecurityDescriptorOwner, LookupPrivilegeValueW,
    SetFileSecurityW, ACL, DACL_SECURITY_INFORMATION, GROUP_SECURITY_INFORMATION,
    LUID_AND_ATTRIBUTES, OBJECT_SECURITY_INFORMATION, OWNER_SECURITY_INFORMATION,
    PSECURITY_DESCRIPTOR, PSID, SE_BACKUP_NAME, SE_PRIVILEGE_ENABLED, SE_RESTORE_NAME,
    SE_TAKE_OWNERSHIP_NAME, TOKEN_ADJUST_PRIVILEGES, TOKEN_PRIVILEGES, TOKEN_QUERY,
};
use windows::Win32::Storage::FileSystem::{
    SetFileAttributesW, SetFileTime, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL,
    FILE_ATTRIBUTE_READONLY, FILE_FLAGS_AND_ATTRIBUTES,
};
use windows::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};
use winfsp::filesystem::{
    DirBuffer, DirInfo, DirMarker, FileInfo, FileSecurity, FileSystemContext,
    ModificationDescriptor, OpenFileInfo, VolumeInfo, WideNameInfo,
};
use winfsp::host::{FileSystemHost, VolumeParams};
use winfsp::service::FileSystemServiceBuilder;
use winfsp::U16CStr;

use crate::journal::DirtyOp;
use crate::router::PoolVfs;
use crate::worker::BackgroundWorker;

const FILE_DIRECTORY_FILE: u32 = 0x0000_0001;
const FSP_CLEANUP_DELETE: u32 = 0x01;
const WINDOWS_TICK: u64 = 10_000_000;
const SEC_TO_UNIX_EPOCH: u64 = 11_644_473_600;

fn system_time_to_filetime(t: Option<SystemTime>) -> u64 {
    let Some(st) = t else { return 0 };
    let Ok(dur) = st.duration_since(UNIX_EPOCH) else {
        return 0;
    };
    (dur.as_secs() + SEC_TO_UNIX_EPOCH) * WINDOWS_TICK + (dur.subsec_nanos() as u64 / 100)
}

fn io_err_to_fsp(err: io::Error) -> winfsp::FspError {
    let status: NTSTATUS = match err.kind() {
        io::ErrorKind::NotFound => STATUS_OBJECT_NAME_NOT_FOUND,
        io::ErrorKind::PermissionDenied => STATUS_ACCESS_DENIED,
        io::ErrorKind::AlreadyExists => STATUS_OBJECT_NAME_COLLISION,
        _ => STATUS_UNSUCCESSFUL,
    };
    status.into()
}

fn u16_to_vpath(name: &U16CStr) -> String {
    let s = name.to_string_lossy();
    s.replace('\\', "/")
}

fn set_dir_info_name(dir_info: &mut DirInfo<255>, name: &str) -> winfsp::Result<()> {
    // IMPORTANT: WinFsp's FSP_FSCTL_DIR_INFO.Size must NOT include a trailing NUL character.
    // winfsp-rs 0.12's `DirInfo::set_name()` appends a NUL and includes it in `Size`, which
    // breaks `FspFileSystemReadDirectoryBuffer` marker matching (Marker "foo" < Entry "foo\0")
    // and causes an infinite duplicate-entry loop when enumerating large directories!
    let wide: Vec<u16> = name.encode_utf16().collect();
    dir_info.set_name_raw(wide.as_slice())
}

fn path_to_wide(path: &Path) -> Vec<u16> {
    path.as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

/// Reads the native NTFS OWNER|GROUP|DACL security descriptor from `path` into `security_descriptor`.
/// Returns the descriptor size in bytes, or `STATUS_BUFFER_OVERFLOW` if the caller's buffer is too small.
fn read_file_security(path: &Path, security_descriptor: Option<&mut [c_void]>) -> winfsp::Result<u64> {
    let wide = path_to_wide(path);
    let info = OWNER_SECURITY_INFORMATION.0
        | GROUP_SECURITY_INFORMATION.0
        | DACL_SECURITY_INFORMATION.0;
    let mut needed: u32 = 0;

    let (buf_ptr, buf_len) = match security_descriptor {
        Some(buf) if !buf.is_empty() => (PSECURITY_DESCRIPTOR(buf.as_mut_ptr()), buf.len() as u32),
        _ => (PSECURITY_DESCRIPTOR(std::ptr::null_mut()), 0),
    };

    let ok = unsafe {
        GetFileSecurityW(
            PCWSTR(wide.as_ptr()),
            info,
            Some(buf_ptr),
            buf_len,
            &mut needed,
        )
    };
    if ok.as_bool() {
        Ok(needed as u64)
    } else {
        let err = unsafe { GetLastError() };
        if err == ERROR_INSUFFICIENT_BUFFER {
            if buf_len == 0 {
                Ok(needed as u64)
            } else {
                Err(STATUS_BUFFER_OVERFLOW.into())
            }
        } else {
            // Non-NTFS or restricted fallback: report 0 bytes rather than breaking file opens
            Ok(0)
        }
    }
}

/// Enables `SeRestorePrivilege`, `SeTakeOwnershipPrivilege`, and `SeBackupPrivilege` on the
/// current process token. Required when NIFS runs as a Windows Service (`NT AUTHORITY\SYSTEM`)
/// so `SetFileSecurityW` can assign an interactive user's SID as the owner of newly created
/// folders such as `$RECYCLE.BIN\<USER-SID>` instead of failing with `ERROR_INVALID_OWNER`.
fn enable_service_privileges() {
    unsafe {
        let mut token = HANDLE::default();
        if OpenProcessToken(
            GetCurrentProcess(),
            TOKEN_ADJUST_PRIVILEGES | TOKEN_QUERY,
            &mut token,
        )
        .is_err()
        {
            return;
        }
        for priv_name in [SE_RESTORE_NAME, SE_TAKE_OWNERSHIP_NAME, SE_BACKUP_NAME] {
            let mut luid = LUID::default();
            if LookupPrivilegeValueW(PCWSTR::null(), priv_name, &mut luid).is_ok() {
                let tp = TOKEN_PRIVILEGES {
                    PrivilegeCount: 1,
                    Privileges: [LUID_AND_ATTRIBUTES {
                        Luid: luid,
                        Attributes: SE_PRIVILEGE_ENABLED,
                    }],
                };
                let _ = AdjustTokenPrivileges(token, false, Some(&tp), 0, None, None);
            }
        }
        let _ = CloseHandle(token);
    }
}

/// Applies a Windows security descriptor modification (`SetFileSecurityW`) to `path`.
fn apply_file_security(path: &Path, security_information: u32, sd_ptr: *mut c_void) -> winfsp::Result<()> {
    if sd_ptr.is_null() || security_information == 0 {
        return Ok(());
    }
    let wide = path_to_wide(path);
    let ok = unsafe {
        SetFileSecurityW(
            PCWSTR(wide.as_ptr()),
            OBJECT_SECURITY_INFORMATION(security_information),
            PSECURITY_DESCRIPTOR(sd_ptr),
        )
    };
    if ok.as_bool() {
        return Ok(());
    }
    // Fallback for non-elevated interactive mounts lacking SeRestorePrivilege:
    // if OWNER/GROUP assignment failed but DACL was also requested, still apply the DACL.
    if (security_information & DACL_SECURITY_INFORMATION.0) != 0
        && security_information != DACL_SECURITY_INFORMATION.0
    {
        let ok_dacl = unsafe {
            SetFileSecurityW(
                PCWSTR(wide.as_ptr()),
                DACL_SECURITY_INFORMATION,
                PSECURITY_DESCRIPTOR(sd_ptr),
            )
        };
        if ok_dacl.as_bool() {
            return Ok(());
        }
    }
    Err(STATUS_ACCESS_DENIED.into())
}

/// Applies an initial security descriptor passed to `create()` (e.g., Recycle Bin creating
/// `$RECYCLE.BIN\<USER-SID>` with a per-user Owner/DACL).
fn apply_initial_security_descriptor(path: &Path, sd: &[c_void]) {
    if sd.is_empty() {
        return;
    }
    let sd_ptr = PSECURITY_DESCRIPTOR(sd.as_ptr() as *mut c_void);
    let mut flags: u32 = 0;
    unsafe {
        let mut owner = PSID::default();
        let mut owner_defaulted = windows::core::BOOL(0);
        if GetSecurityDescriptorOwner(sd_ptr, &mut owner, &mut owner_defaulted).is_ok()
            && !owner.0.is_null()
        {
            flags |= OWNER_SECURITY_INFORMATION.0;
        }
        let mut group = PSID::default();
        let mut group_defaulted = windows::core::BOOL(0);
        if GetSecurityDescriptorGroup(sd_ptr, &mut group, &mut group_defaulted).is_ok()
            && !group.0.is_null()
        {
            flags |= GROUP_SECURITY_INFORMATION.0;
        }
        let mut dacl_present = windows::core::BOOL(0);
        let mut dacl: *mut ACL = std::ptr::null_mut();
        let mut dacl_defaulted = windows::core::BOOL(0);
        if GetSecurityDescriptorDacl(sd_ptr, &mut dacl_present, &mut dacl, &mut dacl_defaulted)
            .is_ok()
            && dacl_present.as_bool()
        {
            flags |= DACL_SECURITY_INFORMATION.0;
        }
    }
    if flags != 0 {
        let _ = apply_file_security(path, flags, sd.as_ptr() as *mut c_void);
    }
}

/// Applies Windows file attributes (`HIDDEN`, `SYSTEM`, `READONLY`, `ARCHIVE`, etc.) to `path`.
fn set_win_attributes(path: &Path, file_attributes: u32, is_dir: bool) {
    if file_attributes == 0 || file_attributes == u32::MAX {
        return;
    }
    let mut attrs = file_attributes;
    if is_dir {
        attrs |= FILE_ATTRIBUTE_DIRECTORY.0;
    } else {
        attrs &= !FILE_ATTRIBUTE_DIRECTORY.0;
    }
    let wide = path_to_wide(path);
    unsafe {
        let _ = SetFileAttributesW(PCWSTR(wide.as_ptr()), FILE_FLAGS_AND_ATTRIBUTES(attrs));
    }
}

fn u64_to_filetime(t: u64) -> Option<FILETIME> {
    if t == 0 || t == u64::MAX {
        return None;
    }
    Some(FILETIME {
        dwLowDateTime: (t & 0xFFFF_FFFF) as u32,
        dwHighDateTime: (t >> 32) as u32,
    })
}

fn set_win_file_times(f: &File, creation: u64, access: u64, write: u64) {
    let ct = u64_to_filetime(creation);
    let at = u64_to_filetime(access);
    let wt = u64_to_filetime(write);
    if ct.is_none() && at.is_none() && wt.is_none() {
        return;
    }
    unsafe {
        let _ = SetFileTime(
            HANDLE(f.as_raw_handle()),
            ct.as_ref().map(|x| x as *const FILETIME),
            at.as_ref().map(|x| x as *const FILETIME),
            wt.as_ref().map(|x| x as *const FILETIME),
        );
    }
}

fn fill_file_info_from_meta(
    info: &mut FileInfo,
    is_dir: bool,
    size: u64,
    modified: Option<SystemTime>,
    read_only: bool,
    raw_attrs: u32,
) {
    let mut attrs = if raw_attrs != 0 {
        if is_dir {
            raw_attrs | FILE_ATTRIBUTE_DIRECTORY.0
        } else {
            raw_attrs & !FILE_ATTRIBUTE_DIRECTORY.0
        }
    } else if is_dir {
        FILE_ATTRIBUTE_DIRECTORY.0
    } else {
        FILE_ATTRIBUTE_NORMAL.0
    };
    if read_only && !is_dir {
        attrs |= FILE_ATTRIBUTE_READONLY.0;
    }
    let ft = system_time_to_filetime(modified);
    info.file_attributes = attrs;
    info.reparse_tag = 0;
    info.file_size = if is_dir { 0 } else { size };
    info.allocation_size = if is_dir { 0 } else { (size + 4095) & !4095 };
    info.creation_time = ft;
    info.last_access_time = ft;
    info.last_write_time = ft;
    info.change_time = ft;
    info.index_number = 0;
    info.hard_links = 0;
    info.ea_size = 0;
}

struct OpenFileHandle {
    file: Option<File>,
    real_path: PathBuf,
    disk_id: i64,
}

pub struct WinFspFileContext {
    vpath: String,
    real_path: Option<PathBuf>,
    is_dir: bool,
    file: Option<Mutex<OpenFileHandle>>,
    dir_buffer: DirBuffer,
    delete_on_close: AtomicBool,
}

pub struct WinFspAdapter {
    vfs: Arc<PoolVfs>,
}

impl WinFspAdapter {
    pub fn new(vfs: Arc<PoolVfs>) -> Self {
        Self { vfs }
    }

    fn refresh_info(&self, ctx: &WinFspFileContext, info: &mut FileInfo) -> winfsp::Result<()> {
        let ro = self.vfs.volume().read_only;
        if ctx.is_dir {
            let (modified, attrs) = ctx
                .real_path
                .as_ref()
                .and_then(|p| fs::metadata(p).ok())
                .map(|m| (m.modified().ok(), m.file_attributes()))
                .unwrap_or((Some(SystemTime::now()), 0));
            fill_file_info_from_meta(info, true, 0, modified, ro, attrs);
            return Ok(());
        }
        if let Some(ref f_mtx) = ctx.file {
            if let Ok(h) = f_mtx.lock() {
                if let Some(ref f) = h.file {
                    let meta = f.metadata().map_err(io_err_to_fsp)?;
                    fill_file_info_from_meta(
                        info,
                        false,
                        meta.len(),
                        meta.modified().ok(),
                        ro,
                        meta.file_attributes(),
                    );
                    return Ok(());
                }
            }
        }
        let st = self.vfs.stat(&ctx.vpath).map_err(io_err_to_fsp)?;
        fill_file_info_from_meta(
            info,
            st.is_dir,
            st.size_bytes,
            st.modified,
            ro,
            st.file_attributes,
        );
        Ok(())
    }
}

impl FileSystemContext for WinFspAdapter {
    type FileContext = WinFspFileContext;

    fn get_security_by_name(
        &self,
        file_name: &U16CStr,
        security_descriptor: Option<&mut [c_void]>,
        _reparse_point_resolver: impl FnOnce(&U16CStr) -> Option<FileSecurity>,
    ) -> winfsp::Result<FileSecurity> {
        let vpath = u16_to_vpath(file_name);
        let st = self.vfs.stat(&vpath).map_err(io_err_to_fsp)?;
        let mut attrs = if st.file_attributes != 0 {
            if st.is_dir {
                st.file_attributes | FILE_ATTRIBUTE_DIRECTORY.0
            } else {
                st.file_attributes & !FILE_ATTRIBUTE_DIRECTORY.0
            }
        } else if st.is_dir {
            FILE_ATTRIBUTE_DIRECTORY.0
        } else {
            FILE_ATTRIBUTE_NORMAL.0
        };
        if self.vfs.volume().read_only && !st.is_dir {
            attrs |= FILE_ATTRIBUTE_READONLY.0;
        }
        let sz_sd = read_file_security(&st.real_path, security_descriptor)?;
        Ok(FileSecurity {
            reparse: false,
            sz_security_descriptor: sz_sd,
            attributes: attrs,
        })
    }

    fn open(
        &self,
        file_name: &U16CStr,
        _create_options: u32,
        _granted_access: u32,
        file_info: &mut OpenFileInfo,
    ) -> winfsp::Result<Self::FileContext> {
        let vpath = u16_to_vpath(file_name);
        let st = self.vfs.stat(&vpath).map_err(io_err_to_fsp)?;
        let ro = self.vfs.volume().read_only;

        fill_file_info_from_meta(
            file_info.as_mut(),
            st.is_dir,
            st.size_bytes,
            st.modified,
            ro,
            st.file_attributes,
        );

        if st.is_dir {
            Ok(WinFspFileContext {
                vpath,
                real_path: Some(st.real_path),
                is_dir: true,
                file: None,
                dir_buffer: DirBuffer::new(),
                delete_on_close: AtomicBool::new(false),
            })
        } else {
            let mut opts = OpenOptions::new();
            opts.read(true);
            if !ro {
                opts.write(true);
            }
            let f = opts
                .open(&st.real_path)
                .or_else(|_| OpenOptions::new().read(true).open(&st.real_path))
                .map_err(io_err_to_fsp)?;
            Ok(WinFspFileContext {
                vpath,
                real_path: Some(st.real_path.clone()),
                is_dir: false,
                file: Some(Mutex::new(OpenFileHandle {
                    file: Some(f),
                    real_path: st.real_path,
                    disk_id: st.disk_id,
                })),
                dir_buffer: DirBuffer::new(),
                delete_on_close: AtomicBool::new(false),
            })
        }
    }

    fn close(&self, _context: Self::FileContext) {}

    fn create(
        &self,
        file_name: &U16CStr,
        create_options: u32,
        _granted_access: u32,
        file_attributes: u32,
        security_descriptor: Option<&[c_void]>,
        allocation_size: u64,
        _extra_buffer: Option<&[u8]>,
        _extra_buffer_is_reparse_point: bool,
        file_info: &mut OpenFileInfo,
    ) -> winfsp::Result<Self::FileContext> {
        if self.vfs.volume().read_only {
            return Err(STATUS_MEDIA_WRITE_PROTECTED.into());
        }
        let vpath = u16_to_vpath(file_name);
        let is_dir = (create_options & FILE_DIRECTORY_FILE) != 0;

        if is_dir {
            self.vfs.mkdir(&vpath).map_err(io_err_to_fsp)?;
            let st = self.vfs.stat(&vpath).map_err(io_err_to_fsp)?;
            set_win_attributes(&st.real_path, file_attributes, true);
            if let Some(sd) = security_descriptor {
                apply_initial_security_descriptor(&st.real_path, sd);
            }
            let attrs = fs::metadata(&st.real_path)
                .map(|m| m.file_attributes())
                .unwrap_or(st.file_attributes);
            fill_file_info_from_meta(file_info.as_mut(), true, 0, st.modified, false, attrs);
            Ok(WinFspFileContext {
                vpath,
                real_path: Some(st.real_path),
                is_dir: true,
                file: None,
                dir_buffer: DirBuffer::new(),
                delete_on_close: AtomicBool::new(false),
            })
        } else {
            let (disk_id, real_path) = self
                .vfs
                .create_empty_file_with_hint(&vpath, allocation_size)
                .map_err(io_err_to_fsp)?;
            set_win_attributes(&real_path, file_attributes, false);
            if let Some(sd) = security_descriptor {
                apply_initial_security_descriptor(&real_path, sd);
            }
            let f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&real_path)
                .map_err(io_err_to_fsp)?;
            let meta = f.metadata().ok();
            let modified = meta.as_ref().and_then(|m| m.modified().ok());
            let attrs = meta.as_ref().map(|m| m.file_attributes()).unwrap_or(0);
            fill_file_info_from_meta(file_info.as_mut(), false, 0, modified, false, attrs);
            Ok(WinFspFileContext {
                vpath,
                real_path: Some(real_path.clone()),
                is_dir: false,
                file: Some(Mutex::new(OpenFileHandle {
                    file: Some(f),
                    real_path,
                    disk_id,
                })),
                dir_buffer: DirBuffer::new(),
                delete_on_close: AtomicBool::new(false),
            })
        }
    }

    fn get_file_info(
        &self,
        context: &Self::FileContext,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        self.refresh_info(context, file_info)
    }

    fn get_security(
        &self,
        context: &Self::FileContext,
        security_descriptor: Option<&mut [c_void]>,
    ) -> winfsp::Result<u64> {
        let Some(ref rp) = context.real_path else {
            return Ok(0);
        };
        read_file_security(rp, security_descriptor)
    }

    fn set_security(
        &self,
        context: &Self::FileContext,
        security_information: u32,
        modification_descriptor: ModificationDescriptor,
    ) -> winfsp::Result<()> {
        if self.vfs.volume().read_only {
            return Err(STATUS_MEDIA_WRITE_PROTECTED.into());
        }
        let sd_ptr = modification_descriptor.as_mut_ptr() as *mut c_void;
        if context.is_dir {
            let paths = self.vfs.existing_dir_paths(&context.vpath);
            if paths.is_empty() {
                if let Some(ref rp) = context.real_path {
                    apply_file_security(rp, security_information, sd_ptr)?;
                }
            } else {
                for p in paths {
                    apply_file_security(&p, security_information, sd_ptr)?;
                }
            }
        } else if let Some(ref rp) = context.real_path {
            apply_file_security(rp, security_information, sd_ptr)?;
        }
        Ok(())
    }

    fn read(
        &self,
        context: &Self::FileContext,
        buffer: &mut [u8],
        offset: u64,
    ) -> winfsp::Result<u32> {
        let Some(ref f_mtx) = context.file else {
            return Err(STATUS_UNSUCCESSFUL.into());
        };
        let mut h = f_mtx.lock().map_err(|_| winfsp::FspError::from(STATUS_UNSUCCESSFUL))?;
        let disk_id = h.disk_id;
        let Some(ref mut f) = h.file else {
            return Err(STATUS_UNSUCCESSFUL.into());
        };
        f.seek(SeekFrom::Start(offset)).map_err(io_err_to_fsp)?;
        let n = f.read(buffer).map_err(io_err_to_fsp)?;
        if n == 0 {
            return Err(STATUS_END_OF_FILE.into());
        }
        drop(h);
        self.vfs.journal().record_read(disk_id);
        Ok(n as u32)
    }

    fn write(
        &self,
        context: &Self::FileContext,
        buffer: &[u8],
        offset: u64,
        write_to_eof: bool,
        constrained_io: bool,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<u32> {
        if self.vfs.volume().read_only {
            return Err(STATUS_MEDIA_WRITE_PROTECTED.into());
        }
        let Some(ref f_mtx) = context.file else {
            return Err(STATUS_UNSUCCESSFUL.into());
        };
        let mut h = f_mtx.lock().map_err(|_| winfsp::FspError::from(STATUS_UNSUCCESSFUL))?;
        let disk_id = h.disk_id;
        let Some(ref mut f) = h.file else {
            return Err(STATUS_UNSUCCESSFUL.into());
        };
        let cur_len = f.metadata().map_err(io_err_to_fsp)?.len();

        let write_pos = if write_to_eof { cur_len } else { offset };
        let to_write = if constrained_io {
            if write_pos >= cur_len {
                fill_file_info_from_meta(file_info, false, cur_len, None, false, 0);
                return Ok(0);
            }
            let max_len = (cur_len - write_pos) as usize;
            &buffer[..buffer.len().min(max_len)]
        } else {
            buffer
        };

        f.seek(SeekFrom::Start(write_pos)).map_err(io_err_to_fsp)?;
        f.write_all(to_write).map_err(io_err_to_fsp)?;
        let meta = f.metadata().map_err(io_err_to_fsp)?;
        fill_file_info_from_meta(
            file_info,
            false,
            meta.len(),
            meta.modified().ok(),
            false,
            meta.file_attributes(),
        );
        drop(h);

        self.vfs.journal().record_with_bytes(
            disk_id,
            context.vpath.trim_start_matches('/'),
            DirtyOp::Write,
            to_write.len() as u64,
        );
        Ok(to_write.len() as u32)
    }

    fn set_file_size(
        &self,
        context: &Self::FileContext,
        new_size: u64,
        set_allocation_size: bool,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        if self.vfs.volume().read_only {
            return Err(STATUS_MEDIA_WRITE_PROTECTED.into());
        }
        if let Some(ref f_mtx) = context.file {
            let mut h = f_mtx.lock().map_err(|_| winfsp::FspError::from(STATUS_UNSUCCESSFUL))?;
            let cur_len = h
                .file
                .as_ref()
                .and_then(|f| f.metadata().ok())
                .map(|m| m.len())
                .unwrap_or(0);

            // If Windows created a 0-byte file first and is now declaring a large file size
            // (e.g., 513 MB .mkv) that won't fit on the initially chosen disk under its
            // max_fill_pct + parity reserve ceiling, seamlessly relocate the empty file to
            // a disk that DOES have enough room BEFORE writing a single byte!
            if cur_len == 0 && new_size > 0 && !self.vfs.disk_has_data_headroom(h.disk_id, new_size) {
                // Close OS handle first so Windows allows removing the empty file on the old disk
                h.file.take();
                let old_path = h.real_path.clone();
                let (new_disk_id, new_path) = self
                    .vfs
                    .relocate_empty_file(&context.vpath, &old_path, new_size)
                    .map_err(io_err_to_fsp)?;
                let new_f = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&new_path)
                    .map_err(io_err_to_fsp)?;
                h.disk_id = new_disk_id;
                h.real_path = new_path;
                h.file = Some(new_f);
            }

            if let Some(ref f) = h.file {
                if !set_allocation_size {
                    f.set_len(new_size).map_err(io_err_to_fsp)?;
                }
                let meta = f.metadata().map_err(io_err_to_fsp)?;
                fill_file_info_from_meta(
                    file_info,
                    false,
                    meta.len(),
                    meta.modified().ok(),
                    false,
                    meta.file_attributes(),
                );
            }
        }
        Ok(())
    }

    fn overwrite(
        &self,
        context: &Self::FileContext,
        _file_attributes: u32,
        _replace_file_attributes: bool,
        _allocation_size: u64,
        _extra_buffer: Option<&[u8]>,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        self.set_file_size(context, 0, false, file_info)
    }

    fn flush(
        &self,
        context: Option<&Self::FileContext>,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        if let Some(ctx) = context {
            if let Some(ref f_mtx) = ctx.file {
                if let Ok(h) = f_mtx.lock() {
                    if let Some(ref f) = h.file {
                        let _ = f.sync_data();
                    }
                }
            }
            let _ = self.refresh_info(ctx, file_info);
        }
        Ok(())
    }

    fn set_basic_info(
        &self,
        context: &Self::FileContext,
        file_attributes: u32,
        creation_time: u64,
        last_access_time: u64,
        last_write_time: u64,
        _last_change_time: u64,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        if self.vfs.volume().read_only {
            return Err(STATUS_MEDIA_WRITE_PROTECTED.into());
        }
        if context.is_dir {
            let paths = self.vfs.existing_dir_paths(&context.vpath);
            if paths.is_empty() {
                if let Some(ref rp) = context.real_path {
                    set_win_attributes(rp, file_attributes, true);
                }
            } else {
                for p in paths {
                    set_win_attributes(&p, file_attributes, true);
                }
            }
        } else {
            if let Some(ref rp) = context.real_path {
                set_win_attributes(rp, file_attributes, false);
            }
            if let Some(ref f_mtx) = context.file {
                if let Ok(h) = f_mtx.lock() {
                    if let Some(ref f) = h.file {
                        set_win_file_times(f, creation_time, last_access_time, last_write_time);
                    }
                }
            }
        }
        self.refresh_info(context, file_info)
    }

    fn read_directory(
        &self,
        context: &Self::FileContext,
        _pattern: Option<&U16CStr>,
        marker: DirMarker,
        buffer: &mut [u8],
    ) -> winfsp::Result<u32> {
        if !context.is_dir {
            return Err(STATUS_NOT_A_DIRECTORY.into());
        }

        if let Ok(dir_lock) = context.dir_buffer.acquire(marker.is_none(), None) {
            let ro = self.vfs.volume().read_only;
            let entries = self.vfs.read_dir(&context.vpath).map_err(io_err_to_fsp)?;
            let mut dir_info = DirInfo::<255>::new();

            // Emit "." and ".." for non-root directories
            let trimmed = context.vpath.trim_matches('/');
            if !trimmed.is_empty() {
                for dot in [".", ".."] {
                    dir_info.reset();
                    fill_file_info_from_meta(dir_info.file_info_mut(), true, 0, None, ro, 0);
                    if set_dir_info_name(&mut dir_info, dot).is_ok() {
                        let _ = dir_lock.write(&mut dir_info);
                    }
                }
            }

            for e in entries {
                dir_info.reset();
                fill_file_info_from_meta(
                    dir_info.file_info_mut(),
                    e.is_dir,
                    e.size_bytes,
                    e.modified,
                    ro,
                    e.file_attributes,
                );
                if set_dir_info_name(&mut dir_info, &e.name).is_ok() {
                    let _ = dir_lock.write(&mut dir_info);
                }
            }
        }

        Ok(context.dir_buffer.read(marker, buffer))
    }

    fn rename(
        &self,
        context: &Self::FileContext,
        file_name: &U16CStr,
        new_file_name: &U16CStr,
        _replace_if_exists: bool,
    ) -> winfsp::Result<()> {
        if self.vfs.volume().read_only {
            return Err(STATUS_MEDIA_WRITE_PROTECTED.into());
        }
        // Release any open OS handle on this context before renaming so Windows NTFS
        // never hits a sharing violation on the source file.
        if let Some(ref f_mtx) = context.file {
            if let Ok(mut h) = f_mtx.lock() {
                h.file.take();
            }
        }
        let from = u16_to_vpath(file_name);
        let to = u16_to_vpath(new_file_name);
        self.vfs.rename(&from, &to).map_err(io_err_to_fsp)
    }

    fn set_delete(
        &self,
        context: &Self::FileContext,
        _file_name: &U16CStr,
        delete_file: bool,
    ) -> winfsp::Result<()> {
        if self.vfs.volume().read_only {
            return Err(STATUS_MEDIA_WRITE_PROTECTED.into());
        }
        if delete_file && context.is_dir {
            let entries = self.vfs.read_dir(&context.vpath).map_err(io_err_to_fsp)?;
            if !entries.is_empty() {
                return Err(STATUS_DIRECTORY_NOT_EMPTY.into());
            }
        }
        context.delete_on_close.store(delete_file, Ordering::SeqCst);
        Ok(())
    }

    fn cleanup(&self, context: &Self::FileContext, _file_name: Option<&U16CStr>, flags: u32) {
        if (flags & FSP_CLEANUP_DELETE) != 0 || context.delete_on_close.load(Ordering::SeqCst) {
            // CRITICAL: Close the underlying OS File handle BEFORE unlinking!
            // Otherwise Windows NTFS marks the file STATUS_DELETE_PENDING until close(),
            // which blocks immediate same-name file replacements with Access Denied (os error 5).
            if let Some(ref f_mtx) = context.file {
                if let Ok(mut h) = f_mtx.lock() {
                    h.file.take();
                }
            }
            if !context.is_dir {
                let _ = self.vfs.remove_file(&context.vpath);
            } else {
                // Remove the empty directory across ALL pool disks holding a copy
                // (so deleting/emptying merged folders like `$RECYCLE.BIN` leaves no remnants).
                let _ = self.vfs.remove_dir(&context.vpath);
            }
        }
    }

    fn get_volume_info(&self, out_volume_info: &mut VolumeInfo) -> winfsp::Result<()> {
        let sp = self.vfs.stat_volume().map_err(io_err_to_fsp)?;
        out_volume_info.total_size = sp.total_bytes;
        out_volume_info.free_size = sp.free_bytes;
        let vname = &self.vfs.volume().name;
        if vname.is_empty() || vname.eq_ignore_ascii_case("default") {
            out_volume_info.set_volume_label("NIFS");
        } else {
            out_volume_info.set_volume_label(&format!("NIFS - {vname}"));
        }
        Ok(())
    }
}

/// Active mounted WinFsp volume handle. Dropping it cleanly unmounts and stops the dispatcher.
pub struct WinFspMount {
    host: FileSystemHost<WinFspAdapter>,
}

impl WinFspMount {
    /// Mounts `vfs` onto a Windows drive letter (e.g. `"Y:"` or `"Z:"`) or directory mount point.
    pub fn mount(vfs: Arc<PoolVfs>, mount_point: &str) -> io::Result<Self> {
        enable_service_privileges();
        winfsp::winfsp_init_or_die();

        let now_ft = system_time_to_filetime(Some(SystemTime::now()));
        let hash = blake3::hash(vfs.volume().name.as_bytes());
        let serial = hash.as_bytes();
        let vol_serial = u32::from_le_bytes([serial[0], serial[1], serial[2], serial[3]]) | 1;

        let mut params = VolumeParams::new();
        params
            .filesystem_name("NIFS")
            .sector_size(4096)
            .sectors_per_allocation_unit(1)
            .max_component_length(255)
            .volume_creation_time(now_ft)
            .volume_serial_number(vol_serial)
            .case_preserved_names(true)
            .unicode_on_disk(true)
            .persistent_acls(true)
            .read_only_volume(vfs.volume().read_only)
            .file_info_timeout(1000);

        let adapter = WinFspAdapter::new(vfs);
        let mut host = FileSystemHost::new(params, adapter)
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("WinFsp host init failed: {e}")))?;

        let mp_clean = mount_point.trim_end_matches('\\');
        host.mount(mp_clean).map_err(|e| {
            io::Error::new(
                io::ErrorKind::Other,
                format!("WinFsp mount '{mp_clean}' failed: {e}"),
            )
        })?;
        host.start()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("WinFsp dispatcher start failed: {e}")))?;

        Ok(Self { host })
    }

    pub fn unmount(&mut self) {
        self.host.unmount();
        self.host.stop();
    }
}

impl Drop for WinFspMount {
    fn drop(&mut self) {
        self.unmount();
    }
}

/// Holds both the active WinFsp mount and optional background auto-sync/scrub worker
/// inside a Windows Service (`FileSystemService`) lifecycle.
pub struct ServiceRuntime {
    mount: WinFspMount,
    worker: Option<BackgroundWorker>,
}

/// Runs NIFS as a native Windows Service via WinFsp's `FileSystemService` (also supports
/// interactive console mode). When started by Windows SCM as `LocalSystem`, the mounted drive
/// letter (e.g. `Z:`) is visible globally to background services like Plex, Sonarr, Lidarr,
/// and Windows SMB shares.
pub fn run_winfsp_service<F>(service_name: &str, start_fn: F) -> io::Result<()>
where
    F: Fn() -> io::Result<(WinFspMount, Option<BackgroundWorker>)>,
{
    let init = winfsp::winfsp_init_or_die();

    let service = FileSystemServiceBuilder::new()
        .with_start(move || {
            let (mount, worker) = start_fn().map_err(|_| winfsp::FspError::from(STATUS_UNSUCCESSFUL))?;
            Ok(ServiceRuntime { mount, worker })
        })
        .with_stop(|ctx| {
            if let Some(rt) = ctx {
                rt.mount.unmount();
                if let Some(ref mut w) = rt.worker {
                    w.stop_and_join();
                }
            }
            Ok(())
        })
        .build(service_name, init)
        .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("WinFsp service create failed: {e}")))?;

    service
        .start()
        .join()
        .map_err(|_| io::Error::new(io::ErrorKind::Other, "WinFsp service thread panicked"))?
        .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("WinFsp service loop error: {e}")))?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use winfsp::U16CString;

    fn read_names_from_raw_buf(buf: &[u8], len: usize) -> Vec<String> {
        let mut names = Vec::new();
        let mut off = 0usize;
        let hdr = std::mem::size_of::<DirInfo<0>>();
        while off + 2 <= len {
            let sz = u16::from_le_bytes([buf[off], buf[off + 1]]) as usize;
            if sz == 0 || off + sz > len {
                break;
            }
            if sz > hdr {
                let name_bytes = &buf[off + hdr..off + sz];
                let u16s: Vec<u16> = name_bytes
                    .chunks_exact(2)
                    .map(|c| u16::from_le_bytes([c[0], c[1]]))
                    .collect();
                let s = String::from_utf16_lossy(&u16s);
                names.push(s);
            }
            off += (sz + 7) & !7;
        }
        names
    }

    #[test]
    fn dirbuffer_pagination_large_directory_has_no_duplicates_or_infinite_loop() {
        let Ok(_init) = winfsp::winfsp_init() else {
            return;
        };

        let db = DirBuffer::new();
        let expected_count = 3_000usize;
        {
            let lock = db.acquire(true, None).expect("acquire");
            let mut di = DirInfo::<255>::new();
            for dot in [".", ".."] {
                di.reset();
                fill_file_info_from_meta(di.file_info_mut(), true, 0, None, false, 0);
                set_dir_info_name(&mut di, dot).unwrap();
                lock.write(&mut di).unwrap();
            }
            for i in 0..expected_count {
                let name = if i % 3 == 0 {
                    format!("Movie ({:04}) [1080p] — Épisode.mkv", i)
                } else {
                    format!("folder_{:04}", i)
                };
                di.reset();
                fill_file_info_from_meta(di.file_info_mut(), i % 2 == 0, 12345, None, false, 0);
                set_dir_info_name(&mut di, &name).unwrap();
                lock.write(&mut di).unwrap();
            }
        }

        let mut seen = std::collections::HashSet::new();
        let mut total = Vec::new();
        let mut marker_str: Option<U16CString> = None;
        let mut iters = 0;
        loop {
            iters += 1;
            assert!(iters < 500, "infinite loop detected in DirBuffer pagination!");
            let mut buf = vec![0u8; 4096];
            let opt_cstr: Option<&U16CStr> = marker_str.as_deref();
            let marker: DirMarker<'_> = unsafe { std::mem::transmute(opt_cstr) };
            let n = db.read(marker, &mut buf) as usize;
            if n == 0 {
                break;
            }
            let batch = read_names_from_raw_buf(&buf, n);
            if batch.is_empty() {
                break;
            }
            let last = batch.last().unwrap().clone();
            for name in batch {
                assert!(
                    seen.insert(name.clone()),
                    "duplicate entry returned during pagination: {name:?}"
                );
                total.push(name);
            }
            marker_str = Some(U16CString::from_str(&last).unwrap());
        }

        assert_eq!(total.len(), expected_count + 2);
    }

    #[test]
    fn winfsp_security_descriptor_and_hidden_system_attributes_roundtrip() {
        use windows::Win32::Storage::FileSystem::{FILE_ATTRIBUTE_HIDDEN, FILE_ATTRIBUTE_SYSTEM};

        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path().join("$RECYCLE.BIN");
        fs::create_dir_all(&dir).unwrap();

        // 1. Setting HIDDEN | SYSTEM attributes sticks on NTFS
        let hs = FILE_ATTRIBUTE_HIDDEN.0 | FILE_ATTRIBUTE_SYSTEM.0;
        set_win_attributes(&dir, hs, true);
        let attrs = fs::metadata(&dir).unwrap().file_attributes();
        assert_ne!(attrs & FILE_ATTRIBUTE_HIDDEN.0, 0, "HIDDEN attribute must persist");
        assert_ne!(attrs & FILE_ATTRIBUTE_SYSTEM.0, 0, "SYSTEM attribute must persist");
        assert_ne!(attrs & FILE_ATTRIBUTE_DIRECTORY.0, 0, "DIRECTORY attribute must persist");

        // 2. Reading security descriptor reports non-zero size and fills a sufficiently sized buffer
        let needed = read_file_security(&dir, None).unwrap();
        assert!(needed > 0, "NTFS directory must return non-zero security descriptor size");
        let mut raw = vec![0u8; needed as usize];
        let sd_slice = unsafe {
            std::slice::from_raw_parts_mut(raw.as_mut_ptr() as *mut c_void, raw.len())
        };
        let written = read_file_security(&dir, Some(sd_slice)).unwrap();
        assert_eq!(written, needed);
    }
}
