//! Private local state. The directory lock is a process lifetime lease, not a data mutex.
use super::DockerError;
use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::Path,
};
use uuid::Uuid;

const NAME: &str = "worker_instance_id";

pub(super) struct Identity {
    pub(super) id: Uuid,
    _lease: DirectoryLease,
}

struct DirectoryLease(File);

impl Drop for DirectoryLease {
    fn drop(&mut self) {
        // A concurrent fork can keep a duplicate open until exec. Closing only
        // our descriptor would delay release until the last copy disappears.
        if self.0.unlock().is_err() {
            tracing::warn!(event = "agent_state_unlock_failed");
        }
    }
}

impl Identity {
    pub(super) fn acquire(dir: &Path) -> Result<Self, DockerError> {
        if !dir.is_absolute() {
            return Err(DockerError::new("docker_state_invalid"));
        }
        let io_error = |e| DockerError::caused("docker_state_unavailable", e);
        match DirBuilder::new().mode(0o700).create(dir) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(io_error(e)),
        }
        let metadata = dir.symlink_metadata().map_err(io_error)?;
        if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
            return Err(DockerError::new("docker_state_invalid"));
        }
        let lease = File::open(dir).map_err(io_error)?;
        lease.try_lock().map_err(|e| match e {
            fs::TryLockError::WouldBlock => DockerError::new("docker_worker_in_use"),
            fs::TryLockError::Error(source) => io_error(source),
        })?;
        let lease = DirectoryLease(lease);
        let path = dir.join(NAME);
        let id = match path.symlink_metadata() {
            Ok(meta) if meta.is_file() => {
                let mut bytes = Vec::new();
                File::open(&path)
                    .map_err(io_error)?
                    .take(37)
                    .read_to_end(&mut bytes)
                    .map_err(io_error)?;
                Uuid::try_parse_ascii(&bytes)
                    .ok()
                    .filter(|id| id.get_version_num() == 4 && id.to_string().as_bytes() == bytes)
                    .ok_or_else(|| DockerError::new("docker_worker_id_invalid"))?
            }
            Ok(_) => return Err(DockerError::new("docker_worker_id_invalid")),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let id = Uuid::new_v4();
                let temp = dir.join(format!(".{NAME}.{id}"));
                let mut file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&temp)
                    .map_err(io_error)?;
                // Publish fully synced bytes without ever replacing an existing identity.
                let published = file
                    .write_all(id.to_string().as_bytes())
                    .and_then(|()| file.sync_all())
                    .and_then(|()| fs::hard_link(&temp, &path));
                let cleanup = fs::remove_file(temp);
                published.map_err(io_error)?;
                cleanup.map_err(io_error)?;
                lease.0.sync_all().map_err(io_error)?;
                id
            }
            Err(e) => return Err(io_error(e)),
        };
        Ok(Self { id, _lease: lease })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn releasing_owner_unlocks_even_with_a_duplicate_descriptor() {
        let dir = std::env::temp_dir().join(format!("maestro-lock-{}", Uuid::new_v4()));
        let owner = Identity::acquire(&dir).unwrap();
        let id = owner.id;
        let duplicate = owner._lease.0.try_clone().unwrap();
        drop(owner);
        let reopened = Identity::acquire(&dir);
        drop(duplicate);
        fs::remove_dir_all(dir).unwrap();
        assert_eq!(reopened.unwrap().id, id);
    }
}
