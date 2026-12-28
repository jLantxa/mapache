//! Encoding of Windows symbolic-link reparse points (MS-FSCC 2.1.2.4).

use windows_sys::Win32::Foundation::{STATUS_BUFFER_TOO_SMALL, STATUS_IO_REPARSE_DATA_INVALID};
use winfsp::{FspError, U16CStr};

const IO_REPARSE_TAG_SYMLINK: u32 = 0xA000_000C;
const SYMLINK_FLAG_RELATIVE: u32 = 0x0000_0001;

/// Builds an `IO_REPARSE_TAG_SYMLINK` buffer with a snapshot-relative target.
fn encode_symlink(relative_target: &str, print_name: &str) -> winfsp::Result<Vec<u8>> {
    let bytes = relative_target.as_bytes();
    if relative_target.starts_with('/')
        || relative_target.starts_with('\\')
        || (bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':')
    {
        return Err(FspError::NTSTATUS(STATUS_IO_REPARSE_DATA_INVALID));
    }
    let substitute_name = relative_target.replace('/', "\\");
    let print_name = print_name.replace('/', "\\");
    let flags = SYMLINK_FLAG_RELATIVE;

    let substitute_wide: Vec<u16> = substitute_name.encode_utf16().collect();
    let print_wide: Vec<u16> = print_name.encode_utf16().collect();
    let substitute_bytes = substitute_wide
        .len()
        .checked_mul(2)
        .filter(|&len| len <= u16::MAX as usize)
        .ok_or(FspError::NTSTATUS(STATUS_IO_REPARSE_DATA_INVALID))?;
    let print_bytes = print_wide
        .len()
        .checked_mul(2)
        .filter(|&len| len <= u16::MAX as usize)
        .ok_or(FspError::NTSTATUS(STATUS_IO_REPARSE_DATA_INVALID))?;
    let data_len = 12usize
        .checked_add(substitute_bytes)
        .and_then(|len| len.checked_add(print_bytes))
        .filter(|&len| len <= u16::MAX as usize)
        .ok_or(FspError::NTSTATUS(STATUS_IO_REPARSE_DATA_INVALID))?;

    let mut out = Vec::with_capacity(8 + data_len);
    out.extend_from_slice(&IO_REPARSE_TAG_SYMLINK.to_le_bytes());
    out.extend_from_slice(&(data_len as u16).to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes()); // Reserved
    out.extend_from_slice(&0u16.to_le_bytes()); // SubstituteNameOffset
    out.extend_from_slice(&(substitute_bytes as u16).to_le_bytes()); // SubstituteNameLength
    out.extend_from_slice(&(substitute_bytes as u16).to_le_bytes()); // PrintNameOffset
    out.extend_from_slice(&(print_bytes as u16).to_le_bytes()); // PrintNameLength
    out.extend_from_slice(&flags.to_le_bytes());
    for unit in &substitute_wide {
        out.extend_from_slice(&unit.to_le_bytes());
    }
    for unit in &print_wide {
        out.extend_from_slice(&unit.to_le_bytes());
    }
    Ok(out)
}

/// Writes a symlink reparse point into `buffer` and returns the number
/// of bytes written, or `STATUS_BUFFER_TOO_SMALL` if `buffer` is too small.
pub(super) fn write_symlink(
    relative_target: &str,
    print_name: &str,
    buffer: &mut [u8],
) -> winfsp::Result<u64> {
    let data = encode_symlink(relative_target, print_name)?;
    if data.len() > buffer.len() {
        return Err(FspError::NTSTATUS(STATUS_BUFFER_TOO_SMALL));
    }
    buffer[..data.len()].copy_from_slice(&data);
    Ok(data.len() as u64)
}

/// Writes a directory entry into a WinFsp readdir buffer using `DirInfo<255>`.
pub(super) fn append_dir_entry(
    buffer: &mut [u8],
    cursor: &mut u32,
    info: &winfsp::filesystem::FileInfo,
    name: &str,
) -> winfsp::Result<bool> {
    use winfsp::filesystem::{DirInfo, WideNameInfo as _};

    let mut dir_info = DirInfo::<255>::new();
    dir_info.reset();
    *dir_info.file_info_mut() = info.clone();
    dir_info.set_name(name)?;
    Ok(dir_info.append_to_buffer(buffer, cursor))
}

pub(super) fn finalize_dir_buffer(buffer: &mut [u8], cursor: &mut u32) {
    use winfsp::filesystem::WideNameInfo as _;
    winfsp::filesystem::DirInfo::<255>::finalize_buffer(buffer, cursor);
}

pub(super) fn path_to_string(path: &U16CStr) -> String {
    path.to_string_lossy().replace('/', "\\")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_symlink_reparse_layout() {
        let data = encode_symlink("../ids/abcd", "../ids/abcd").unwrap();
        let name = "..\\ids\\abcd";
        let name_bytes = name.len() * 2;
        assert_eq!(data.len(), 20 + 2 * name_bytes);
        assert_eq!(
            u32::from_le_bytes(data[0..4].try_into().unwrap()),
            IO_REPARSE_TAG_SYMLINK
        );
        assert_eq!(
            u16::from_le_bytes(data[4..6].try_into().unwrap()) as usize,
            12 + 2 * name_bytes
        );
        assert_eq!(u16::from_le_bytes(data[8..10].try_into().unwrap()), 0);
        assert_eq!(
            u16::from_le_bytes(data[10..12].try_into().unwrap()) as usize,
            name_bytes
        );
        assert_eq!(
            u16::from_le_bytes(data[12..14].try_into().unwrap()) as usize,
            name_bytes
        );
        assert_eq!(
            u16::from_le_bytes(data[14..16].try_into().unwrap()) as usize,
            name_bytes
        );
        assert_eq!(
            u32::from_le_bytes(data[16..20].try_into().unwrap()),
            SYMLINK_FLAG_RELATIVE
        );

        let expected_name: Vec<u8> = name.encode_utf16().flat_map(|u| u.to_le_bytes()).collect();
        assert_eq!(&data[20..20 + name_bytes], &expected_name);
        assert_eq!(&data[20 + name_bytes..], &expected_name);
    }

    #[test]
    fn relative_symlink_respects_buffer_size() {
        let data = encode_symlink("target", "target").unwrap();
        let mut small = vec![0u8; data.len() - 1];
        let err = write_symlink("target", "target", &mut small).unwrap_err();
        assert_eq!(err.to_ntstatus(), STATUS_BUFFER_TOO_SMALL);

        let mut exact = vec![0u8; data.len()];
        assert_eq!(
            write_symlink("target", "target", &mut exact).unwrap(),
            data.len() as u64
        );
        assert_eq!(exact, data);
    }

    #[test]
    fn resolved_symlink_paths_are_relative_to_the_link_parent() {
        let data = encode_symlink("../target/file", "/target/file").unwrap();
        assert_eq!(
            u32::from_le_bytes(data[16..20].try_into().unwrap()),
            SYMLINK_FLAG_RELATIVE
        );
        let name_bytes = u16::from_le_bytes(data[10..12].try_into().unwrap()) as usize;
        let name = String::from_utf16(
            &data[20..20 + name_bytes]
                .as_chunks::<2>()
                .0
                .iter()
                .map(|pair| u16::from_le_bytes(*pair))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        assert_eq!(name, "..\\target\\file");
    }
}
