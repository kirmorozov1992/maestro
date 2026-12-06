use std::{error::Error, fmt};

/// Stable, non-sensitive categories for storage failures.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StorageErrorCode {
    Connection,
    Migration,
    Query,
    UniqueConstraint,
    ForeignKeyConstraint,
    NotFound,
    AlreadyExists,
    Conflict,
    InvariantViolation,
    InvalidData,
}

impl StorageErrorCode {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Connection => "connection",
            Self::Migration => "migration",
            Self::Query => "query",
            Self::UniqueConstraint => "unique_constraint",
            Self::ForeignKeyConstraint => "foreign_key_constraint",
            Self::NotFound => "not_found",
            Self::AlreadyExists => "already_exists",
            Self::Conflict => "conflict",
            Self::InvariantViolation => "invariant_violation",
            Self::InvalidData => "invalid_data",
        }
    }
}

/// Storage failure with a safe public representation and the original cause
/// retained for internal diagnostics.
pub(crate) struct StorageError {
    code: StorageErrorCode,
    source: Box<dyn Error + Send + Sync>,
}

impl StorageError {
    pub(crate) fn with_source(
        code: StorageErrorCode,
        source: impl Error + Send + Sync + 'static,
    ) -> Self {
        Self {
            code,
            source: Box::new(source),
        }
    }

    pub(crate) fn from_sqlx(source: sqlx::Error) -> Self {
        let code = match &source {
            sqlx::Error::Database(error) if error.is_unique_violation() => {
                StorageErrorCode::UniqueConstraint
            }
            sqlx::Error::Database(error) if error.is_foreign_key_violation() => {
                StorageErrorCode::ForeignKeyConstraint
            }
            _ => StorageErrorCode::Query,
        };
        Self::with_source(code, source)
    }

    pub(crate) const fn code(&self) -> StorageErrorCode {
        self.code
    }
}

impl fmt::Debug for StorageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StorageError")
            .field("code", &self.code.as_str())
            .field("source", &"<redacted>")
            .finish()
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "SQLite storage operation failed ({})",
            self.code.as_str()
        )
    }
}

impl Error for StorageError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.source.as_ref())
    }
}

#[cfg(test)]
mod tests {
    use super::{StorageError, StorageErrorCode};
    use std::{error::Error, io};

    #[test]
    fn diagnostics_are_safe_and_keep_the_original_source() {
        let error = StorageError::with_source(
            StorageErrorCode::Query,
            io::Error::other("private SQL parameters"),
        );

        assert_eq!(error.to_string(), "SQLite storage operation failed (query)");
        assert!(!format!("{error:?}").contains("private SQL parameters"));
        assert_eq!(
            error
                .source()
                .expect("source should be retained")
                .to_string(),
            "private SQL parameters"
        );
    }
}
