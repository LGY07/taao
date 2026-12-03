use std::future::Future;
use std::pin::pin;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context, Poll, Wake, Waker};

#[cfg(feature = "event")]
use async_channel::Receiver;
use tao::event::Event;
use tao::event_loop::{ControlFlow, EventLoop, EventLoopWindowTarget};

use tao::platform::run_return::EventLoopExtRunReturn;

use crate::BlockOnError;

struct EventLoopWake {
    proxy: tao::event_loop::EventLoopProxy<()>,
    notified: AtomicBool,
}

impl Wake for EventLoopWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.notified.swap(true, Ordering::AcqRel)
            && let Err(error) = self.proxy.send_event(())
        {
            #[cfg(feature = "tracing")]
            tracing::trace!(target: "taao::block_on", %error, "Tao wake notification was rejected");
            #[cfg(not(feature = "tracing"))]
            let _ = error;
        }
    }
}

#[cfg(not(feature = "event"))]
struct EventFeatureDisabled;

#[cfg(feature = "event")]
type Operations = Option<Receiver<crate::event::tao::Operation>>;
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

fn wait_on_pending(control_flow: &mut ControlFlow) {
    if *control_flow != ControlFlow::Exit {
        *control_flow = ControlFlow::Wait;
    }
}

pub(crate) fn block_on<F>(
    event_loop: &mut EventLoop<()>,
    future: F,
) -> Result<F::Output, BlockOnError>
where
    F: Future,
{
    let proxy = event_loop.create_proxy();
    run(
        event_loop,
        future,
        |_, _, _| {},
        empty_operations(),
        proxy,
        wait_on_pending,
    )
}

#[cfg(feature = "event")]
pub(crate) fn block_on_with_events<F, Output>(
    event_loop: &mut EventLoop<()>,
    handler: F,
) -> Result<Output, BlockOnError>
where
    F: std::ops::AsyncFnOnce(crate::event::Event) -> Output,
{
    let proxy = event_loop.create_proxy();
    let (event, events, operations) = crate::event::tao::Event::new(proxy.clone());
    let future = async move { handler(event).await };
    run(
        event_loop,
        future,
        move |event, _, _| {
            if let Some(event) = crate::event::tao::from_tao(event) {
                events.send(event);
            }
        },
        Some(operations),
        proxy,
        wait_on_pending,
    )
}

pub(crate) fn block_on_with_callback<F, C>(
    event_loop: &mut EventLoop<()>,
    future: F,
    callback: C,
) -> Result<F::Output, BlockOnError>
where
    F: Future,
    C: FnMut(Event<'_, ()>, &EventLoopWindowTarget<()>, &mut ControlFlow),
{
    let proxy = event_loop.create_proxy();
    run(
        event_loop,
        future,
        callback,
        empty_operations(),
        proxy,
        |_| {},
    )
}

fn run<F, C, P>(
    event_loop: &mut EventLoop<()>,
    future: F,
    mut callback: C,
    _operations: Operations,
    proxy: tao::event_loop::EventLoopProxy<()>,
    mut on_pending: P,
) -> Result<F::Output, BlockOnError>
where
    F: Future,
    C: FnMut(Event<'_, ()>, &EventLoopWindowTarget<()>, &mut ControlFlow),
    P: FnMut(&mut ControlFlow),
{
    #[cfg(feature = "tracing")]
    tracing::debug!(target: "taao::block_on", backend = "tao", "starting event-loop future");
    let wake = Arc::new(EventLoopWake {
        proxy,
        notified: AtomicBool::new(true),
    });
    let waker = Waker::from(Arc::clone(&wake));
    let mut context = Context::from_waker(&waker);
    let mut future = pin!(future);
    let mut output = None;

    event_loop.run_return(|event, _target, _control_flow| {
        let is_user_event = matches!(&event, Event::UserEvent(()));
        let should_poll =
            matches!(&event, Event::NewEvents(_) | Event::MainEventsCleared) || is_user_event;

        #[cfg(feature = "event")]
        if let Some(operations) = &_operations {
            while let Ok(operation) = operations.try_recv() {
                operation(_target, _control_flow);
            }
        }

        if matches!(&event, Event::NewEvents(tao::event::StartCause::Init)) {
            *_control_flow = ControlFlow::Wait;
        }
        if !is_user_event {
            callback(event, _target, _control_flow);
        }

        if is_user_event {
            wake.notified.store(false, Ordering::Release);
        }

        if output.is_some() {
            *_control_flow = ControlFlow::Exit;
            return;
        }

        if should_poll {
            wake.notified.store(false, Ordering::Release);
            if let Poll::Ready(result) = future.as_mut().poll(&mut context) {
                output = Some(result);
                *_control_flow = ControlFlow::Exit;
                #[cfg(feature = "tracing")]
                tracing::debug!(target: "taao::block_on", backend = "tao", "future completed");
            } else {
                on_pending(_control_flow);
            }
        }
    });

    match output {
        Some(output) => Ok(output),
        None => {
            #[cfg(feature = "tracing")]
            tracing::error!(target: "taao::block_on", backend = "tao", "event loop exited before the future completed");
            Err(BlockOnError::EventLoopExited)
        }
    }
}
