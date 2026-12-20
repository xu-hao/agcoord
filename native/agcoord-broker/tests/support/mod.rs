use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

/// A connection to the socket of the broker serving `state_dir`. A path too long for
/// `sockaddr_un` is reached through a descriptor of the state directory. The socket of a
/// broker that has exited refuses the connection, and before a broker binds there is none.
pub fn connect_broker_socket(state_dir: &Path) -> std::io::Result<OwnedFd> {
    let sock_path = state_dir.join("broker.sock");
    let c_path = std::ffi::CString::new(sock_path.as_os_str().as_bytes()).unwrap();
    // SAFETY: socket receives constant arguments and returns a new descriptor or -1.
    let raw_fd =
        unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_SEQPACKET | libc::SOCK_CLOEXEC, 0) };
    if raw_fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `raw_fd` is a new descriptor that nothing else owns.
    let fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };
    // SAFETY: sockaddr_un is plain data, valid when zeroed.
    let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
    let mut _dir_fd = None;
    let connect_c_path = if c_path.as_bytes_with_nul().len() <= addr.sun_path.len() {
        c_path
    } else {
        let dir_c = std::ffi::CString::new(state_dir.as_os_str().as_bytes()).unwrap();
        // SAFETY: open receives a NUL-terminated path and returns a new descriptor or -1.
        let raw_dir = unsafe {
            libc::open(
                dir_c.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
            )
        };
        if raw_dir < 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: `raw_dir` is a new descriptor that nothing else owns.
        let dir_fd = unsafe { OwnedFd::from_raw_fd(raw_dir) };
        let proc_path = format!("/proc/self/fd/{}/broker.sock", dir_fd.as_raw_fd());
        _dir_fd = Some(dir_fd);
        std::ffi::CString::new(proc_path).unwrap()
    };
    let path_bytes = connect_c_path.as_bytes_with_nul();
    assert!(path_bytes.len() <= addr.sun_path.len());
    for (slot, byte) in addr.sun_path.iter_mut().zip(path_bytes.iter()) {
        *slot = *byte as libc::c_char;
    }
    let addr_len = std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t;
    // SAFETY: `addr` is an initialized sockaddr_un of `addr_len` bytes for a live socket.
    let rc = unsafe {
        libc::connect(
            fd.as_raw_fd(),
            (&raw const addr).cast::<libc::sockaddr>(),
            addr_len,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(fd)
}
