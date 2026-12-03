use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

#[cfg(feature = "event")]
use futures_lite::StreamExt;
use taao::EventLoopBlockOn;
#[cfg(feature = "event")]
use taao::event::Submitter;

#[cfg(feature = "event")]
async fn submit_value(submitter: &impl Submitter) -> Result<usize, taao::event::SubmitError> {
    #[cfg(feature = "tao")]
    return submitter.submit(|_, _| 42).await;
    #[cfg(feature = "winit")]
    return submitter.submit(|_| 42).await;
}

fn assert_self_wake_is_preserved(event_loop: &mut impl EventLoopBlockOn) {
    let mut polls = 0;
    let result = event_loop
        .block_on(std::future::poll_fn(|context| {
            polls += 1;
            if polls == 1 {
                // Multiple wakes during poll must schedule one subsequent poll.
                for _ in 0..8 {
                    context.waker().wake_by_ref();
                }
                Poll::Pending
            } else {
                Poll::Ready(42)
            }
        }))
        .unwrap();
    assert_eq!(result, 42);
    assert_eq!(polls, 2);
}

struct WakeFromThread(Option<std::sync::Arc<std::sync::atomic::AtomicBool>>);

#[cfg(feature = "event")]
fn assert_pending_submissions_resolve_when_run_ends(event_loop: &mut impl EventLoopBlockOn) {
    eprintln!("event-loop stage: pending submissions and shutdown");
    let pending = event_loop
        .block_on_with_events(async |event| {
            let mut pending = Vec::new();
            // Fill the 64-operation queue and leave one submission waiting for capacity.
            // Backends may still execute queued operations during their final callbacks.
            for _ in 0..65 {
                let submitter = event.submitter();
                let mut submission = Box::pin(async move { submit_value(&submitter).await });
                assert!(
                    futures_lite::future::poll_once(submission.as_mut())
                        .await
                        .is_none()
                );
                pending.push(submission);
            }
            pending
        })
        .unwrap();
    eprintln!("event-loop stage: checking pending submission results");
    for (index, submission) in pending.into_iter().enumerate() {
        let result = futures_lite::future::block_on(submission);
        if index == 64 {
            // This submission was waiting for capacity and was never enqueued.
            assert_eq!(result, Err(taao::event::SubmitError));
        } else {
            assert!(matches!(result, Ok(42) | Err(taao::event::SubmitError)));
        }
    }
}

impl Future for WakeFromThread {
    type Output = usize;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        if let Some(ready) = &self.0 {
            if ready.load(Ordering::Acquire) {
                return Poll::Ready(42);
            }
        } else {
            let ready = Arc::new(AtomicBool::new(false));
            self.0 = Some(Arc::clone(&ready));
            let waker = context.waker().clone();
            drop(std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(50));
                ready.store(true, Ordering::Release);
                waker.wake();
            }));
        }
        Poll::Pending
    }
}

#[cfg(all(feature = "tao", any(target_os = "linux", target_os = "windows")))]
fn tao_event_loop() -> tao::event_loop::EventLoop<taao::FuturePoll> {
    #[cfg(target_os = "windows")]
    {
        use tao::platform::windows::EventLoopBuilderExtWindows;

        let mut builder = tao::event_loop::EventLoopBuilder::<taao::FuturePoll>::with_user_event();
        builder.with_any_thread(true);
        builder.build()
    }
    #[cfg(target_os = "linux")]
    {
        use tao::platform::unix::EventLoopBuilderExtUnix;

        let mut builder = tao::event_loop::EventLoopBuilder::<taao::FuturePoll>::with_user_event();
        builder.with_any_thread(true);
        builder.build()
    }
}

#[cfg(all(feature = "winit", any(target_os = "linux", target_os = "windows")))]
fn winit_event_loop() -> winit::event_loop::EventLoop<taao::FuturePoll> {
    #[cfg(target_os = "windows")]
    {
        use winit::platform::windows::EventLoopBuilderExtWindows;

        let mut builder = winit::event_loop::EventLoop::<taao::FuturePoll>::with_user_event();
        builder.with_any_thread(true);
        builder.build().unwrap()
    }
    #[cfg(target_os = "linux")]
    {
        use winit::platform::x11::EventLoopBuilderExtX11;

        let mut builder = winit::event_loop::EventLoop::<taao::FuturePoll>::with_user_event();
        builder.with_x11().with_any_thread(true);
        builder.build().unwrap()
    }
}

#[cfg(all(feature = "tao", any(target_os = "linux", target_os = "windows")))]
#[test]
fn tao_event_loop_wakes_futures_and_runs_submitted_operations() {
    eprintln!("event-loop stage: creating tao backend");
    let mut event_loop = tao_event_loop();

    assert_eq!(std::mem::size_of::<taao::FuturePoll>(), 0);
    eprintln!("event-loop stage: self-wake");
    assert_self_wake_is_preserved(&mut event_loop);

    eprintln!("event-loop stage: unwoken future");
    // Backend callbacks and loop phases must not poll an unwoken future.
    let mut polls = 0;
    let mut cycles = 0;
    assert_eq!(
        event_loop.block_on_with_callback(
            std::future::poll_fn(|_| {
                polls += 1;
                Poll::<()>::Pending
            }),
            |event, _, flow| {
                *flow = tao::event_loop::ControlFlow::Poll;
                if matches!(event, tao::event::Event::MainEventsCleared) {
                    cycles += 1;
                    if cycles >= 8 {
                        *flow = tao::event_loop::ControlFlow::Exit;
                    }
                }
            }
        ),
        Err(taao::BlockOnError::EventLoopExited)
    );
    assert!(cycles >= 8);
    assert_eq!(polls, 1);

    eprintln!("event-loop stage: cross-thread wake");
    assert_eq!(event_loop.block_on(WakeFromThread(None)).unwrap(), 42);

    eprintln!("event-loop stage: callback and window creation");
    // The callback can borrow non-Send local state, create a window directly, and
    // receive raw events while the future waits for an actual cross-thread wake.
    let caller_thread = std::thread::current().id();
    let mut callbacks = 0;
    let mut window = None;
    assert_eq!(
        event_loop
            .block_on_with_callback(WakeFromThread(None), |event, target, _control_flow| {
                assert_eq!(std::thread::current().id(), caller_thread);
                assert!(!matches!(
                    event,
                    tao::event::Event::UserEvent(taao::FuturePoll)
                ));
                if matches!(
                    event,
                    tao::event::Event::NewEvents(tao::event::StartCause::Init)
                ) {
                    window = Some(
                        tao::window::WindowBuilder::new()
                            .with_visible(false)
                            .build(target)
                            .unwrap(),
                    );
                }
                callbacks += 1;
            })
            .unwrap(),
        42
    );
    assert!(callbacks > 0);
    assert!(window.is_some());
    drop(window);

    eprintln!("event-loop stage: callback control flow");
    // Control flow set by the callback must survive polling a pending future.
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(20);
    assert_eq!(
        event_loop.block_on_with_callback(
            std::future::pending::<()>(),
            |event, _target, control_flow| {
                #[cfg(target_os = "windows")]
                let reached_deadline = matches!(
                    event,
                    tao::event::Event::NewEvents(tao::event::StartCause::ResumeTimeReached { .. })
                );
                // Tao 0.38's GTK loop can block indefinitely in WaitUntil without
                // an external event: it does not arm a timer for the deadline.
                #[cfg(target_os = "linux")]
                let reached_deadline = {
                    let _ = event;
                    std::time::Instant::now() >= deadline
                };
                if reached_deadline {
                    *control_flow = tao::event_loop::ControlFlow::Exit;
                } else {
                    #[cfg(target_os = "windows")]
                    {
                        *control_flow = tao::event_loop::ControlFlow::WaitUntil(deadline);
                    }
                    #[cfg(target_os = "linux")]
                    {
                        *control_flow = tao::event_loop::ControlFlow::Poll;
                    }
                }
            }
        ),
        Err(taao::BlockOnError::EventLoopExited)
    );
    assert_eq!(
        event_loop
            .block_on_with_callback(async { 7 }, |_, _, _| {})
            .unwrap(),
        7
    );

    #[cfg(feature = "event")]
    assert_pending_submissions_resolve_when_run_ends(&mut event_loop);

    #[cfg(feature = "event")]
    assert!(
        event_loop
            .block_on_with_events(async |mut event| {
                eprintln!("event-loop stage: submitted window and event stream");
                let caller_thread = std::thread::current().id();
                let submitter = event.submitter();
                let worker_submitter = submitter.clone();
                drop(submitter);
                let (result_sender, result_receiver) = async_channel::bounded(1);
                let worker = std::thread::spawn(move || {
                    let result = futures_lite::future::block_on(worker_submitter.submit(
                        move |target, _control_flow| {
                            (
                                tao::window::WindowBuilder::new().build(target).unwrap(),
                                std::thread::current().id() == caller_thread,
                            )
                        },
                    ));
                    result_sender.send_blocking(result).unwrap();
                });
                let receive_events = async move {
                    loop {
                        match event.next().await {
                            Some(taao::event::EventKind::Tao(tao::event::Event::WindowEvent {
                                ..
                            }))
                            | Some(taao::event::EventKind::TaoScaleFactorChanged { .. }) => {
                                break true;
                            }
                            Some(_) => continue,
                            None => break false,
                        }
                    }
                };
                let (result, got_window_event) =
                    futures_lite::future::zip(result_receiver.recv(), receive_events).await;
                let (window, ran_on_event_loop_thread) = result.unwrap().unwrap();
                worker.join().unwrap();
                drop(window);
                ran_on_event_loop_thread && got_window_event
            })
            .unwrap()
    );

    #[cfg(feature = "event")]
    {
        let submitter = event_loop
            .block_on_with_events(async |event| {
                let submitter = event.submitter();
                eprintln!("event-loop stage: retained submitter");
                assert_eq!(submit_value(&event).await, Ok(42));
                drop(event);
                assert_eq!(submit_value(&submitter).await, Ok(42));
                submitter
            })
            .unwrap();
        assert_eq!(
            futures_lite::future::block_on(submitter.submit(|_, _| ())),
            Err(taao::event::SubmitError)
        );
    }

    #[cfg(feature = "event")]
    assert_eq!(
        event_loop.block_on_with_events(async |event| {
            eprintln!("event-loop stage: submitted exit");
            let _ = event
                .submit(|_target, control_flow| {
                    *control_flow = tao::event_loop::ControlFlow::Exit;
                })
                .await;
            std::future::pending::<()>().await;
        }),
        Err(taao::BlockOnError::EventLoopExited)
    );
}

#[cfg(all(feature = "winit", any(target_os = "linux", target_os = "windows")))]
#[test]
fn winit_event_loop_wakes_futures_and_runs_submitted_operations() {
    eprintln!("event-loop stage: creating winit backend");
    let mut event_loop = winit_event_loop();

    assert_eq!(std::mem::size_of::<taao::FuturePoll>(), 0);
    eprintln!("event-loop stage: self-wake");
    assert_self_wake_is_preserved(&mut event_loop);

    eprintln!("event-loop stage: unwoken future");
    // Backend callbacks and loop phases must not poll an unwoken future.
    let mut polls = 0;
    let mut cycles = 0;
    assert_eq!(
        event_loop.block_on_with_callback(
            std::future::poll_fn(|_| {
                polls += 1;
                Poll::<()>::Pending
            }),
            |event, active| {
                active.set_control_flow(winit::event_loop::ControlFlow::Poll);
                if matches!(event, winit::event::Event::AboutToWait) {
                    cycles += 1;
                    if cycles >= 8 {
                        active.exit();
                    }
                }
            }
        ),
        Err(taao::BlockOnError::EventLoopExited)
    );
    assert!(cycles >= 8);
    assert_eq!(polls, 1);

    eprintln!("event-loop stage: cross-thread wake");
    assert_eq!(event_loop.block_on(WakeFromThread(None)).unwrap(), 42);

    eprintln!("event-loop stage: callback and window creation");
    // The callback can borrow non-Send local state, create a window directly, and
    // receive raw events while the future waits for an actual cross-thread wake.
    let caller_thread = std::thread::current().id();
    let mut callbacks = 0;
    let mut window = None;
    assert_eq!(
        event_loop
            .block_on_with_callback(WakeFromThread(None), |event, target| {
                assert_eq!(std::thread::current().id(), caller_thread);
                assert!(!matches!(
                    event,
                    winit::event::Event::UserEvent(taao::FuturePoll)
                ));
                if matches!(event, winit::event::Event::Resumed) {
                    window = Some(
                        target
                            .create_window(
                                winit::window::Window::default_attributes().with_visible(false),
                            )
                            .unwrap(),
                    );
                }
                callbacks += 1;
            })
            .unwrap(),
        42
    );
    assert!(callbacks > 0);
    assert!(window.is_some());
    drop(window);

    assert_eq!(
        event_loop.block_on_with_callback(std::future::pending::<()>(), |_, active| {
            active.exit();
        }),
        Err(taao::BlockOnError::EventLoopExited)
    );

    eprintln!("event-loop stage: callback control flow");
    // Control flow set by the callback must survive polling a pending future.
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(20);
    assert_eq!(
        event_loop.block_on_with_callback(std::future::pending::<()>(), |event, target| {
            if matches!(
                event,
                winit::event::Event::NewEvents(winit::event::StartCause::ResumeTimeReached { .. })
            ) {
                target.exit();
            } else {
                target.set_control_flow(winit::event_loop::ControlFlow::WaitUntil(deadline));
            }
        }),
        Err(taao::BlockOnError::EventLoopExited)
    );
    assert_eq!(
        event_loop
            .block_on_with_callback(async { 7 }, |_, _| {})
            .unwrap(),
        7
    );

    #[cfg(feature = "event")]
    assert_pending_submissions_resolve_when_run_ends(&mut event_loop);

    #[cfg(feature = "event")]
    assert!(
        event_loop
            .block_on_with_events(async |mut event| {
                eprintln!("event-loop stage: submitted window and event stream");
                let caller_thread = std::thread::current().id();
                let submitter = event.submitter();
                let worker_submitter = submitter.clone();
                drop(submitter);
                let (result_sender, result_receiver) = async_channel::bounded(1);
                let worker = std::thread::spawn(move || {
                    let result = futures_lite::future::block_on(worker_submitter.submit(
                        move |event_loop| {
                            (
                                event_loop
                                    .create_window(winit::window::Window::default_attributes())
                                    .unwrap(),
                                std::thread::current().id() == caller_thread,
                            )
                        },
                    ));
                    result_sender.send_blocking(result).unwrap();
                });
                let receive_events = async move {
                    loop {
                        match event.next().await {
                            Some(taao::event::EventKind::Winit(
                                winit::event::Event::WindowEvent { .. },
                            )) => break true,
                            Some(_) => continue,
                            None => break false,
                        }
                    }
                };
                let (result, got_window_event) =
                    futures_lite::future::zip(result_receiver.recv(), receive_events).await;
                let (window, ran_on_event_loop_thread) = result.unwrap().unwrap();
                worker.join().unwrap();
                drop(window);
                ran_on_event_loop_thread && got_window_event
            })
            .unwrap()
    );

    #[cfg(feature = "event")]
    {
        let submitter = event_loop
            .block_on_with_events(async |event| {
                let submitter = event.submitter();
                eprintln!("event-loop stage: retained submitter");
                assert_eq!(submit_value(&event).await, Ok(42));
                drop(event);
                assert_eq!(submit_value(&submitter).await, Ok(42));
                submitter
            })
            .unwrap();
        assert_eq!(
            futures_lite::future::block_on(submitter.submit(|_| ())),
            Err(taao::event::SubmitError)
        );
    }

    #[cfg(feature = "event")]
    assert_eq!(
        event_loop.block_on_with_events(async |event| {
            eprintln!("event-loop stage: submitted exit");
            let _ = event.submit(|event_loop| event_loop.exit()).await;
            std::future::pending::<()>().await;
        }),
        Err(taao::BlockOnError::EventLoopExited)
    );
}
