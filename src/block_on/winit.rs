use std::future::Future;
use std::pin::Pin;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context, Poll, Wake, Waker};

#[cfg(feature = "event")]
use async_channel::Receiver;
use winit::application::ApplicationHandler;
use winit::event::Event as WinitEvent;
use winit::event::{DeviceEvent, StartCause, WindowEvent};
use winit::event_loop::{ActiveEventLoop, ControlFlow, EventLoop};
use winit::platform::run_on_demand::EventLoopExtRunOnDemand;
use winit::window::WindowId;

use crate::BlockOnError;

struct EventLoopWake {
    proxy: winit::event_loop::EventLoopProxy<crate::FuturePoll>,
    notified: AtomicBool,
}

impl Wake for EventLoopWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.notified.swap(true, Ordering::AcqRel)
            && let Err(error) = self.proxy.send_event(crate::FuturePoll)
        {
            #[cfg(feature = "tracing")]
            tracing::trace!(target: "taao::block_on", %error, "winit wake notification was rejected");
            #[cfg(not(feature = "tracing"))]
            let _ = error;
        }
    }
}

struct Driver<F: Future, C, P> {
    callback: C,
    on_pending: P,
    future: Pin<Box<F>>,
    output: Option<F::Output>,
    wake: Arc<EventLoopWake>,
    waker: Waker,
    #[cfg(feature = "event")]
    operations: Option<Receiver<crate::event::winit::Operation>>,
}

impl<
    F: Future,
    C: FnMut(WinitEvent<crate::FuturePoll>, &ActiveEventLoop),
    P: FnMut(&ActiveEventLoop),
> Driver<F, C, P>
{
    fn send(&mut self, event: WinitEvent<crate::FuturePoll>, event_loop: &ActiveEventLoop) {
        (self.callback)(event, event_loop);
    }

    #[cfg(feature = "event")]
    fn process_operations(&self, event_loop: &ActiveEventLoop) {
        if let Some(operations) = &self.operations {
            while let Ok(operation) = operations.try_recv() {
                operation(event_loop);
            }
        }
    }

    fn poll(&mut self, event_loop: &ActiveEventLoop) {
        if self.output.is_some() {
            return;
        }

        self.wake.notified.store(false, Ordering::Release);
        let mut context = Context::from_waker(&self.waker);
        if let Poll::Ready(output) = self.future.as_mut().poll(&mut context) {
            self.output = Some(output);
            // Windows may enter its wait once more before observing the exit flag.
            event_loop.set_control_flow(ControlFlow::Poll);
            event_loop.exit();
            #[cfg(feature = "tracing")]
            tracing::debug!(target: "taao::block_on", backend = "winit", "future completed");
        }
    }
}

impl<
    F: Future,
    C: FnMut(WinitEvent<crate::FuturePoll>, &ActiveEventLoop),
    P: FnMut(&ActiveEventLoop),
> ApplicationHandler<crate::FuturePoll> for Driver<F, C, P>
{
    fn new_events(&mut self, event_loop: &ActiveEventLoop, _cause: StartCause) {
        self.send(WinitEvent::NewEvents(_cause), event_loop);
        if matches!(_cause, StartCause::Init) {
            self.poll(event_loop);
        }
    }

    fn window_event(
        &mut self,
        event_loop: &ActiveEventLoop,
        _window_id: WindowId,
        _event: WindowEvent,
    ) {
        self.send(
            WinitEvent::WindowEvent {
                window_id: _window_id,
                event: _event,
            },
            event_loop,
        );
    }

    fn device_event(
        &mut self,
        event_loop: &ActiveEventLoop,
        _device_id: winit::event::DeviceId,
        _event: DeviceEvent,
    ) {
        self.send(
            WinitEvent::DeviceEvent {
                device_id: _device_id,
                event: _event,
            },
            event_loop,
        );
    }

    fn resumed(&mut self, event_loop: &ActiveEventLoop) {
        self.send(WinitEvent::Resumed, event_loop);
    }

    fn user_event(&mut self, event_loop: &ActiveEventLoop, _: crate::FuturePoll) {
        #[cfg(feature = "event")]
        self.process_operations(event_loop);
        self.poll(event_loop);
        if event_loop.exiting() {
            event_loop.set_control_flow(ControlFlow::Poll);
        }
    }

    fn about_to_wait(&mut self, event_loop: &ActiveEventLoop) {
        self.send(WinitEvent::AboutToWait, event_loop);
        if self.output.is_none() && !event_loop.exiting() {
            (self.on_pending)(event_loop);
        }
    }

    fn suspended(&mut self, event_loop: &ActiveEventLoop) {
        self.send(WinitEvent::Suspended, event_loop);
    }

    fn memory_warning(&mut self, event_loop: &ActiveEventLoop) {
        self.send(WinitEvent::MemoryWarning, event_loop);
    }
}

#[cfg(not(feature = "event"))]
struct EventFeatureDisabled;

#[cfg(feature = "event")]
type Operations = Option<Receiver<crate::event::winit::Operation>>;
#[cfg(not(feature = "event"))]
type Operations = EventFeatureDisabled;

fn empty_operations() -> Operations {
    #[cfg(feature = "event")]
    {
        None
    }
    #[cfg(not(feature = "event"))]
    {
        EventFeatureDisabled
    }
}

fn wait_on_pending(event_loop: &ActiveEventLoop) {
    event_loop.set_control_flow(ControlFlow::Wait);
}

pub(crate) fn block_on<F>(
    event_loop: &mut EventLoop<crate::FuturePoll>,
    future: F,
) -> Result<F::Output, BlockOnError>
where
    F: Future,
{
    run(
        event_loop,
        future,
        |_, _| {},
        empty_operations(),
        wait_on_pending,
    )
}

#[cfg(feature = "event")]
pub(crate) fn block_on_with_events<F, Output>(
    event_loop: &mut EventLoop<crate::FuturePoll>,
    handler: F,
) -> Result<Output, BlockOnError>
where
    F: std::ops::AsyncFnOnce(crate::event::Event) -> Output,
{
    let proxy = event_loop.create_proxy();
    let (event, events, operations) = crate::event::winit::Event::new(proxy);
    let future = async move { handler(event).await };
    run(
        event_loop,
        future,
        move |event, _| {
            events.send(crate::event::EventKind::Winit(event));
        },
        Some(operations),
        wait_on_pending,
    )
}

pub(crate) fn block_on_with_callback<F, C>(
    event_loop: &mut EventLoop<crate::FuturePoll>,
    future: F,
    mut callback: C,
) -> Result<F::Output, BlockOnError>
where
    F: Future,
    C: FnMut(WinitEvent<crate::FuturePoll>, &ActiveEventLoop),
{
    event_loop.set_control_flow(ControlFlow::Wait);
    run(
        event_loop,
        future,
        move |event, active| {
            callback(event, active);
            if active.exiting() {
                active.set_control_flow(ControlFlow::Poll);
            }
        },
        empty_operations(),
        |_| {},
    )
}

fn run<F, C, P>(
    event_loop: &mut EventLoop<crate::FuturePoll>,
    future: F,
    callback: C,
    _operations: Operations,
    on_pending: P,
) -> Result<F::Output, BlockOnError>
where
    F: Future,
    C: FnMut(WinitEvent<crate::FuturePoll>, &ActiveEventLoop),
    P: FnMut(&ActiveEventLoop),
{
    #[cfg(feature = "tracing")]
    tracing::debug!(target: "taao::block_on", backend = "winit", "starting event-loop future");
    let wake = Arc::new(EventLoopWake {
        proxy: event_loop.create_proxy(),
        notified: AtomicBool::new(true),
    });
    let waker = Waker::from(Arc::clone(&wake));
    let mut driver = Driver {
        callback,
        on_pending,
        future: Box::pin(future),
        output: None,
        wake,
        waker,
        #[cfg(feature = "event")]
        operations: _operations,
    };

    let result = event_loop.run_app_on_demand(&mut driver);
    #[cfg(feature = "event")]
    crate::event::close_operations(&driver.operations);
    if let Err(error) = result {
        #[cfg(feature = "tracing")]
        tracing::error!(target: "taao::block_on", backend = "winit", %error, "failed to run event loop");
        return Err(BlockOnError::Backend(error.to_string()));
    }

    match driver.output {
        Some(output) => Ok(output),
        None => {
            #[cfg(feature = "tracing")]
            tracing::error!(target: "taao::block_on", backend = "winit", "event loop exited before the future completed");
            Err(BlockOnError::EventLoopExited)
        }
    }
}
