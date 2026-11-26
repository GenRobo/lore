// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
use std::ffi::c_void;
use std::io;
use std::os::windows::io::AsRawHandle;
use std::os::windows::io::FromRawHandle;
use std::os::windows::io::OwnedHandle;
use std::ptr::addr_of_mut;
use std::ptr::null_mut;
use std::time::Duration;

use tokio::net::windows::named_pipe::ClientOptions;
use tokio::net::windows::named_pipe::NamedPipeClient;
use tokio::net::windows::named_pipe::NamedPipeServer;
use tokio::net::windows::named_pipe::ServerOptions;
use windows_sys::Win32::Foundation::ERROR_PIPE_BUSY;
use windows_sys::Win32::Foundation::ERROR_SUCCESS;
use windows_sys::Win32::Foundation::LocalFree;
use windows_sys::Win32::Security::Authorization::ConvertSidToStringSidW;
use windows_sys::Win32::Security::Authorization::ConvertStringSecurityDescriptorToSecurityDescriptorW;
use windows_sys::Win32::Security::Authorization::GetSecurityInfo;
use windows_sys::Win32::Security::Authorization::SDDL_REVISION_1;
use windows_sys::Win32::Security::Authorization::SE_KERNEL_OBJECT;
use windows_sys::Win32::Security::GetTokenInformation;
use windows_sys::Win32::Security::OWNER_SECURITY_INFORMATION;
use windows_sys::Win32::Security::PSID;
use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
use windows_sys::Win32::Security::SECURITY_MAX_SID_SIZE;
use windows_sys::Win32::Security::TOKEN_QUERY;
use windows_sys::Win32::Security::TOKEN_USER;
use windows_sys::Win32::Security::TokenUser;
use windows_sys::Win32::System::Threading::GetCurrentProcess;
use windows_sys::Win32::System::Threading::OpenProcessToken;

pub(super) type Client = NamedPipeClient;
pub(super) type Server = NamedPipeServer;

struct LocalAllocation(*mut c_void);

impl Drop for LocalAllocation {
    fn drop(&mut self) {
        // SAFETY: each allocation below is returned by a LocalFree-compatible Windows API.
        unsafe { LocalFree(self.0) };
    }
}

// SAFETY: sid must designate a live SID for the duration of the call.
unsafe fn sid_text(sid: PSID) -> io::Result<String> {
    let mut text = null_mut();
    if unsafe { ConvertSidToStringSidW(sid, &mut text) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let _allocation = LocalAllocation(text.cast());
    // SAFETY: this API returns a NUL-terminated Unicode string on success.
    let mut len = 0;
    unsafe {
        while *text.add(len) != 0 {
            len += 1;
        }
        String::from_utf16(std::slice::from_raw_parts(text, len)).map_err(io::Error::other)
    }
}

fn user_sid() -> io::Result<String> {
    let mut token = null_mut();
    // SAFETY: the process pseudo-handle is valid; token is an owned output handle.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let token = unsafe { OwnedHandle::from_raw_handle(token) };
    // TokenUser consists of one aligned TOKEN_USER and the SID it points into.
    const WORDS: usize =
        (size_of::<TOKEN_USER>() + SECURITY_MAX_SID_SIZE as usize).div_ceil(size_of::<usize>());
    let mut storage = [0usize; WORDS];
    let mut len = 0;
    // SAFETY: storage is aligned for TOKEN_USER, and its byte capacity is passed exactly.
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            storage.as_mut_ptr().cast(),
            size_of_val(&storage) as u32,
            &mut len,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    unsafe { sid_text((*storage.as_ptr().cast::<TOKEN_USER>()).User.Sid) }
}

fn name(key: &str, sid: &str) -> String {
    format!(r"\\.\pipe\lore-mounted-{sid}-{key}")
}

pub(super) async fn connect(key: &str, _repository: &std::path::Path) -> io::Result<Client> {
    let sid = user_sid()?;
    let name = name(key, &sid);
    let pipe = loop {
        // Tokio opens with SECURITY_IDENTIFICATION, not impersonation. No
        // command data is written before authenticating the *open handle*.
        match ClientOptions::new().open(&name) {
            Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            other => break other?,
        }
    };
    {
        let mut owner = null_mut();
        let mut descriptor = null_mut();
        // SAFETY: output pointers live through the call. The owner's SID points
        // into the returned descriptor until it is freed below.
        let code = unsafe {
            GetSecurityInfo(
                pipe.as_raw_handle(),
                SE_KERNEL_OBJECT,
                OWNER_SECURITY_INFORMATION,
                &mut owner,
                null_mut(),
                null_mut(),
                null_mut(),
                &mut descriptor,
            )
        };
        if code != ERROR_SUCCESS {
            return Err(io::Error::from_raw_os_error(code as i32));
        }
        let _allocation = LocalAllocation(descriptor);
        if owner.is_null() || unsafe { sid_text(owner)? } != sid {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "mounted workspace pipe owner is not the current user",
            ));
        }
    }
    Ok(pipe)
}

pub(super) struct Listener {
    name: String,
    sddl: Vec<u16>,
    next: NamedPipeServer,
}

impl Listener {
    pub(super) fn bind(key: &str, _repository: &std::path::Path) -> io::Result<Self> {
        let sid = user_sid()?;
        let name = name(key, &sid);
        // Explicit owner even for elevated tokens whose default owner may be
        // BUILTIN\\Administrators. Protected DACL grants only this user access.
        let sddl: Vec<u16> = format!("O:{sid}D:P(A;;GA;;;{sid})\0")
            .encode_utf16()
            .collect();
        let next = Self::instance(&name, &sddl, true)?;
        Ok(Self { name, sddl, next })
    }

    fn instance(name: &str, sddl: &[u16], first: bool) -> io::Result<NamedPipeServer> {
        let mut descriptor = null_mut();
        // SAFETY: sddl is a NUL-terminated string; the descriptor is retained
        // until CreateNamedPipe has copied the security attributes.
        if unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                sddl.as_ptr(),
                SDDL_REVISION_1,
                &mut descriptor,
                null_mut(),
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        let _allocation = LocalAllocation(descriptor);
        let mut attrs = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor,
            bInheritHandle: 0,
        };
        unsafe {
            ServerOptions::new()
                .first_pipe_instance(first)
                .reject_remote_clients(true)
                .create_with_security_attributes_raw(name, addr_of_mut!(attrs).cast())
        }
    }

    pub(super) async fn accept(&mut self) -> io::Result<NamedPipeServer> {
        self.next.connect().await?;
        // Keep the name continuously owned between clients (no squatting gap).
        let next = Self::instance(&self.name, &self.sddl, false)?;
        Ok(std::mem::replace(&mut self.next, next))
    }
}
