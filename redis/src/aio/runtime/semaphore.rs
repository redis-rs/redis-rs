use super::Runtime;

/// Semaphore type that wraps either tokio's or smol's
#[derive(Debug)]
pub(crate) enum Semaphore {
    #[cfg(feature = "tokio-comp")]
    Tokio(tokio::sync::Semaphore),
    #[cfg(feature = "smol-comp")]
    Smol(smol::lock::Semaphore),
}

#[expect(dead_code, reason = "Fields are only used for their Drop impl")]
pub(crate) enum SemaphorePermit<'a> {
    #[cfg(feature = "tokio-comp")]
    Tokio(tokio::sync::SemaphorePermit<'a>),
    #[cfg(feature = "smol-comp")]
    Smol(smol::lock::SemaphoreGuard<'a>),
}

impl Semaphore {
    pub fn new(n: usize) -> Self {
        match Runtime::locate() {
            #[cfg(feature = "tokio-comp")]
            Runtime::Tokio => Self::Tokio(tokio::sync::Semaphore::new(n)),
            #[cfg(feature = "smol-comp")]
            Runtime::Smol => Self::Smol(smol::lock::Semaphore::new(n)),
        }
    }

    pub async fn acquire(&self) -> SemaphorePermit<'_> {
        match self {
            // unwrap cannot fail because we don't close the semaphore.
            #[cfg(feature = "tokio-comp")]
            Self::Tokio(sem) => SemaphorePermit::Tokio(sem.acquire().await.unwrap()),
            #[cfg(feature = "smol-comp")]
            Self::Smol(sem) => SemaphorePermit::Smol(sem.acquire().await),
        }
    }

    pub fn try_acquire(&self) -> Option<SemaphorePermit<'_>> {
        Some(match self {
            #[cfg(feature = "tokio-comp")]
            Self::Tokio(sem) => SemaphorePermit::Tokio(sem.try_acquire().ok()?),
            #[cfg(feature = "smol-comp")]
            Self::Smol(sem) => SemaphorePermit::Smol(sem.try_acquire()?),
        })
    }
}
