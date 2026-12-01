use std::{
    fs::{self, File},
    io::{BufRead, BufReader, ErrorKind},
    os::fd::AsRawFd,
    path::Path,
};

use anyhow::Context;
use serde_json::{Value, json};

use crate::Result;

pub(crate) fn filesystem_info(directory: &Path) -> Result<Value> {
    let mountinfo = match File::open("/proc/self/mountinfo") {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Value::Null),
        Err(error) => return Err(error).context("opening /proc/self/mountinfo"),
    };
    let workspace =
        File::open(directory).context("opening workload directory for mount metadata")?;
    // The fd's mount ID identifies the actual mount even when mounts are stacked
    // at the same path or when the caller's workspace path contains symlinks.
    let fdinfo = fs::read(format!("/proc/self/fdinfo/{}", workspace.as_raw_fd()))
        .context("reading workload directory mount ID")?;
    let id = fdinfo
        .split(|&byte| byte == b'\n')
        .find_map(|line| line.strip_prefix(b"mnt_id:"))
        .map(<[u8]>::trim_ascii)
        .filter(|id| !id.is_empty() && id.iter().all(u8::is_ascii_digit))
        .context("missing mount ID for workload directory")?;
    find_mount(BufReader::new(mountinfo), id)
}

fn fields(line: &[u8]) -> impl Iterator<Item = &[u8]> {
    line.trim_ascii()
        .split(|byte| byte.is_ascii_whitespace())
        .filter(|field| !field.is_empty())
}

fn find_mount(mut mounts: impl BufRead, id: &[u8]) -> Result<Value> {
    let mut line = Vec::new();
    while mounts.read_until(b'\n', &mut line)? != 0 {
        if fields(&line).next() == Some(id) {
            return read_mount(&line);
        }
        line.clear();
    }
    anyhow::bail!(
        "workload mount ID {} not found in mountinfo",
        String::from_utf8_lossy(id)
    )
}

fn read_mount(line: &[u8]) -> Result<Value> {
    let separator = line
        .windows(3)
        .position(|bytes| bytes == b" - ")
        .context("missing mountinfo field separator")?;
    let mut before = fields(&line[..separator]);
    let mut after = fields(&line[separator + 3..]);
    let mount_point = before.nth(4).context("missing mount point")?;
    let mount_options = before.next().context("missing mount options")?;
    let kind = after.next().context("missing filesystem type")?;
    let source = after.next().context("missing mount source")?;
    let filesystem_options = after.next().context("missing filesystem options")?;
    Ok(json!({
        "type": String::from_utf8_lossy(kind),
        "source": decode(source),
        "mount_point": decode(mount_point),
        "mount_options": String::from_utf8_lossy(mount_options),
        "filesystem_options": String::from_utf8_lossy(filesystem_options),
    }))
}

fn decode(mut field: &[u8]) -> String {
    if !field.contains(&b'\\') {
        return String::from_utf8_lossy(field).into_owned();
    }
    let mut bytes = Vec::with_capacity(field.len());
    while let Some((&first, rest)) = field.split_first() {
        let escaped = match field.get(..4) {
            Some(b"\\040") => Some(b' '),
            Some(b"\\011") => Some(b'\t'),
            Some(b"\\012") => Some(b'\n'),
            Some(b"\\134") => Some(b'\\'),
            _ => None,
        };
        if let Some(byte) = escaped {
            bytes.push(byte);
            field = &field[4..];
        } else {
            bytes.push(first);
            field = rest;
        }
    }
    String::from_utf8_lossy_owned(bytes)
}
