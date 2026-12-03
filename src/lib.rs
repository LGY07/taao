//! Run futures on a Tao or winit event-loop thread.
//!
//! taao bridges the [Tao](https://github.com/tauri-apps/tao) or [winit](https://docs.rs/winit)
//! event loop and async Rust: it drives the event loop on the current thread while polling a
//! future, and notifies the event-loop thread through the event-loop proxy whenever the future
//! is woken.
//!
//! Exactly one backend feature must be enabled: `tao` (default) or `winit`.
//!
//! # Running a future
//!
//! Call [`EventLoopBlockOn::block_on`] on the backend event loop; it returns the future's
//! output once the future completes:
//!
//! ```no_run
//! # #[cfg(feature = "tao")]
//! # fn run() -> Result<(), taao::BlockOnError> {
//! use taao::EventLoopBlockOn;
//!
//! let mut event_loop = tao::event_loop::EventLoopBuilder::<taao::FuturePoll>::with_user_event().build();
//! let answer = event_loop.block_on(async { 42 })?;
//! assert_eq!(answer, 42);
//! # Ok(())
//! # }
//! # fn main() {
//! #     #[cfg(feature = "tao")]
//! #     let _ = run();
//! # }
//! ```
//!
//! With the `winit` feature, the same call works on the winit event loop.
//!
//! For synchronous event handling without an event queue, use
//! [`EventLoopBlockOn::block_on_with_callback`]. It receives raw backend events and
//! the backend context directly on the event-loop thread, without the `event` feature.
//!
//! # Events and event-loop operations
//!
//! With the `event` feature, `EventLoopBlockOn::block_on_with_events` additionally hands
//! the future an `event::Event`: a stream of backend events plus `event::Submitter::submit`
//! for running closures on the event-loop thread. Use `event::Event::submitter` to get
//! a cloneable handle for submitting from separate tasks. Import `taao::event::Submitter`
//! to call `.submit(...)` on either handle. See the `event` module.
//!
//! # Features
//!
//! | Feature   | Description                                                         | Default |
//! |-----------|---------------------------------------------------------------------|---------|
//! | `tao`     | Use the Tao backend                                                 | Yes     |
//! | `winit`   | Use the winit backend                                               | No      |
//! | `event`   | Enable the event stream and `Submitter::submit`                       | No      |
//! | `tracing` | Enable diagnostic logging                                           | No      |

#![cfg_attr(docsrs, feature(doc_cfg))]

#[cfg(all(feature = "tao", feature = "winit", not(docsrs)))]
compile_error!("features `tao` and `winit` are mutually exclusive");

#[cfg(not(any(feature = "tao", feature = "winit")))]
compile_error!("enable exactly one backend feature: `tao` or `winit`");

#[cfg(feature = "tao")]
pub use tao;

#[cfg(feature = "winit")]
pub use winit;

mod block_on;
#[cfg(feature = "event")]
pub mod event;

use std::fmt;
use std::future::Future;
#[cfg(feature = "event")]
use std::ops::AsyncFnOnce;

/// Zero-sized request to poll the future on the event-loop thread.
///
/// Build the backend event loop with this user-event type using `with_user_event()`.
/// Notifications are handled internally and are not forwarded to callbacks or streams.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FuturePoll;

#[cfg(any(
    all(feature = "tao", not(target_os = "ios")),
    all(feature = "winit", not(any(target_os = "ios", target_arch = "wasm32")))
))]
/// Extension trait that runs a future to completion on the backend's event-loop thread.
///
/// Implemented for [`tao::event_loop::EventLoop<taao::FuturePoll>`](https://docs.rs/tao/0.37/tao/event_loop/struct.EventLoop.html) with the `tao` feature and for
/// [`winit::event_loop::EventLoop<taao::FuturePoll>`](https://docs.rs/winit/0.30/winit/event_loop/struct.EventLoop.html) with the `winit` feature. Both implementations are
/// unavailable on iOS, where the platform must drive the event loop, and the winit one is
/// additionally unavailable for WebAssembly.
pub trait EventLoopBlockOn {
    /// Runs `future` on the event-loop thread and returns its output.
    ///
    /// While the future is pending, the event loop keeps dispatching backend events.
    /// Whenever the future wakes its task, taao sends a user event through the event-loop
    /// proxy so the future is polled again on the event-loop thread.
    ///
    /// Returns [`BlockOnError::EventLoopExited`] if the event loop exits before the future
    /// completes, or [`BlockOnError::Backend`] if the backend rejects the request to run
    /// the loop.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # #[cfg(feature = "tao")]
    /// # fn run() -> Result<(), taao::BlockOnError> {
    /// use taao::EventLoopBlockOn;
    ///
    /// let mut event_loop = tao::event_loop::EventLoopBuilder::<taao::FuturePoll>::with_user_event().build();
    /// let answer = event_loop.block_on(async { 42 })?;
    /// assert_eq!(answer, 42);
    /// # Ok(())
    /// # }
    /// # fn main() {
    /// #     #[cfg(feature = "tao")]
    /// #     let _ = run();
    /// # }
    /// ```
    fn block_on<F>(&mut self, future: F) -> Result<F::Output, BlockOnError>
    where
        F: Future;

    /// Runs `future` with a synchronous callback on the event-loop thread.
    ///
    /// The callback receives raw backend events, including loop-phase events, but not
    /// internal wake notifications. No event queue or `event` feature is required.
    /// It may borrow local state. Keep it short to avoid delaying the future and events.
    /// If shared state changes make the future ready, wake it explicitly; backend events
    /// alone do not trigger another poll.
    /// The backend context allows window creation, control-flow changes, and loop exit.
    /// Returns the future's output or the same errors as [`block_on`](Self::block_on).
    ///
    /// ```no_run
    /// # #[cfg(feature = "tao")]
    /// # fn run() -> Result<(), taao::BlockOnError> {
    /// use taao::EventLoopBlockOn;
    /// let mut event_loop = tao::event_loop::EventLoopBuilder::<taao::FuturePoll>::with_user_event().build();
    /// let mut count = 0;
    /// let value = event_loop.block_on_with_callback(async { 42 }, |event, target, flow| {
    ///     count += 1;
    ///     // Handle the event or create a window using target here.
    /// })?;
    /// assert_eq!(value, 42);
    /// # Ok(())
    /// # }
    /// # fn main() {}
    /// ```
    #[cfg(feature = "tao")]
    fn block_on_with_callback<F, C>(
        &mut self,
        future: F,
        callback: C,
    ) -> Result<F::Output, BlockOnError>
    where
        F: Future,
        C: FnMut(
            tao::event::Event<'_, crate::FuturePoll>,
            &tao::event_loop::EventLoopWindowTarget<crate::FuturePoll>,
            &mut tao::event_loop::ControlFlow,
        );

    /// Runs `future` with a synchronous callback on the event-loop thread.
    ///
    /// The callback receives raw backend events, including loop-phase events, but not
    /// internal wake notifications. No event queue or `event` feature is required.
    /// It may borrow local state. Keep it short to avoid delaying the future and events.
    /// If shared state changes make the future ready, wake it explicitly; backend events
    /// alone do not trigger another poll.
    /// The backend context allows window creation, control-flow changes, and loop exit.
    /// Returns the future's output or the same errors as [`block_on`](Self::block_on).
    ///
    /// ```no_run
    /// # fn run() -> Result<(), Box<dyn std::error::Error>> {
    /// use taao::EventLoopBlockOn;
    /// let mut event_loop = winit::event_loop::EventLoop::<taao::FuturePoll>::with_user_event().build()?;
    /// let mut count = 0;
    /// let value = event_loop.block_on_with_callback(async { 42 }, |event, active| {
    ///     count += 1;
    ///     // Handle the event or create a window using active here.
    /// })?;
    /// assert_eq!(value, 42);
    /// # Ok(())
    /// # }
    /// # fn main() {}
    /// ```
    #[cfg(all(feature = "winit", not(feature = "tao")))]
    fn block_on_with_callback<F, C>(
        &mut self,
        future: F,
        callback: C,
    ) -> Result<F::Output, BlockOnError>
    where
        F: Future,
        C: FnMut(winit::event::Event<crate::FuturePoll>, &winit::event_loop::ActiveEventLoop);

    /// Runs `future` on the event-loop thread like [`block_on`](EventLoopBlockOn::block_on),
    /// and additionally passes it an [`event::Event`] handle.
    ///
    /// The handle is a stream of backend events and provides
    /// [`submit`](event::Submitter::submit) for running operations on the event-loop thread.
    /// See the [`event`] module.
    ///
    /// Requires the `event` feature.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # #[cfg(all(feature = "event", feature = "tao"))]
    /// # fn run() -> Result<(), taao::BlockOnError> {
    /// use futures_lite::StreamExt;
    /// use taao::EventLoopBlockOn;
    ///
    /// let mut event_loop = tao::event_loop::EventLoopBuilder::<taao::FuturePoll>::with_user_event().build();
    /// event_loop.block_on_with_events(async |mut events| {
    ///     while let Some(kind) = events.next().await {
    ///         // Handle backend events here.
    ///         # let _ = kind;
    ///     }
    /// })
    /// # }
    /// # fn main() {
    /// #     #[cfg(all(feature = "event", feature = "tao"))]
    /// #     let _ = run();
    /// # }
    /// ```
    #[cfg(feature = "event")]
    fn block_on_with_events<F, Output>(&mut self, handler: F) -> Result<Output, BlockOnError>
    where
        F: AsyncFnOnce(event::Event) -> Output;
}

/// Error returned when driving a future on the event-loop thread fails.
#[derive(Debug, Eq, PartialEq)]
pub enum BlockOnError {
    /// The event loop exited before the future completed.
    EventLoopExited,
    /// The backend reported an error while running the event loop.
    Backend(String),
}

impl fmt::Display for BlockOnError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EventLoopExited => {
                formatter.write_str("event loop exited before the future completed")
            }
            Self::Backend(message) => write!(formatter, "event loop error: {message}"),
        }
    }
}

impl std::error::Error for BlockOnError {}

#[cfg(all(feature = "tao", not(target_os = "ios")))]
impl EventLoopBlockOn for tao::event_loop::EventLoop<crate::FuturePoll> {
    fn block_on<F>(&mut self, future: F) -> Result<F::Output, BlockOnError>
    where
        F: Future,
    {
        block_on::tao::block_on(self, future)
    }

    fn block_on_with_callback<F, C>(
        &mut self,
        future: F,
        callback: C,
    ) -> Result<F::Output, BlockOnError>
    where
        F: Future,
        C: FnMut(
            tao::event::Event<'_, crate::FuturePoll>,
            &tao::event_loop::EventLoopWindowTarget<crate::FuturePoll>,
            &mut tao::event_loop::ControlFlow,
        ),
    {
        block_on::tao::block_on_with_callback(self, future, callback)
    }

    #[cfg(feature = "event")]
    fn block_on_with_events<F, Output>(&mut self, handler: F) -> Result<Output, BlockOnError>
    where
        F: AsyncFnOnce(event::Event) -> Output,
    {
        block_on::tao::block_on_with_events(self, handler)
    }
}

// All-feature documentation uses Tao's callback signature, like the root event API.
#[cfg(all(
    feature = "winit",
    not(feature = "tao"),
    not(any(target_os = "ios", target_arch = "wasm32"))
))]
impl EventLoopBlockOn for winit::event_loop::EventLoop<crate::FuturePoll> {
    fn block_on<F>(&mut self, future: F) -> Result<F::Output, BlockOnError>
    where
        F: Future,
    {
        block_on::winit::block_on(self, future)
    }

    fn block_on_with_callback<F, C>(
        &mut self,
        future: F,
        callback: C,
    ) -> Result<F::Output, BlockOnError>
    where
        F: Future,
        C: FnMut(winit::event::Event<crate::FuturePoll>, &winit::event_loop::ActiveEventLoop),
    {
        block_on::winit::block_on_with_callback(self, future, callback)
    }

    #[cfg(feature = "event")]
    fn block_on_with_events<F, Output>(&mut self, handler: F) -> Result<Output, BlockOnError>
    where
        F: AsyncFnOnce(event::Event) -> Output,
    {
        block_on::winit::block_on_with_events(self, handler)
    }
}

#[cfg(test)]
mod tests {
    use super::BlockOnError;

    #[test]
    fn block_on_errors_have_stable_display_messages() {
        assert_eq!(
            BlockOnError::EventLoopExited.to_string(),
            "event loop exited before the future completed"
        );
        assert_eq!(
            BlockOnError::Backend("unavailable".to_owned()).to_string(),
            "event loop error: unavailable"
        );
    }
}
