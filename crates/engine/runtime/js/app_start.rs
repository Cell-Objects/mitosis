// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use super::*;

pub(super) const HANDLER: &str = "isolateStart"; // SHIELD

const MOST_CPU_MS: u32 = 10_000; // SHIELD

impl Worker { // SHIELD
    pub(crate) fn start_app(&mut self) -> Result<bool> { // SHIELD
        let Some(inner) = self.inner.as_mut() else {
            return Ok(false);
        };
        let (mut locker, _cells) = inner.lock();
        v8::scope!(let hs, &mut *locker);
        let context = inner.realm(hs).context; // SHIELD
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        let tc = &mut tc.init();
        advance_io_time(tc);

        let watch = BUILD_WATCH.with_borrow(Clone::clone);
        if watch
            .as_ref()
            .is_some_and(|watch| !watch.arm(tc.thread_safe_handle())) // SHIELD
        {
            return Err(anyhow!("the build was stopped before {HANDLER} ran")); // SHIELD
        } // SHIELD

        let state = &inner.runtime_state; // SHIELD
        let context = IoContext::with_resource_limits(state.isolate, Some(ResourceLimits { // SHIELD
            cpu_ms: Some( // SHIELD
                crate::engine_api::default_cpu_limit_ms() // SHIELD
                    .map_or(MOST_CPU_MS, |node| node.min(MOST_CPU_MS)), // SHIELD
            ), // SHIELD
            sub_requests: None, // SHIELD
        })); // SHIELD
        let turn = turn_watch::enter(state); // SHIELD
        let guard = CurrentGuard::enter(context.clone());
        turn_watch::charge(state, &context); // SHIELD
        let returned = handler(tc).and_then(|found| { // SHIELD
            let Some((app, start)) = found else { // SHIELD
                return Ok(None);
            };
            let env = harness_env(tc)?;
            match start.call(tc, app, &[env]) { // SHIELD
                Some(returned) => Ok(Some(returned)), // SHIELD
                None => Err(anyhow!("{HANDLER} threw: {}", exc!(tc))), // SHIELD
            } // SHIELD
        }); // SHIELD
        tc.perform_microtask_checkpoint();
        let mut left = 0; // SHIELD
        for (op, timer, work) in asyncrt::take_spawns() { // SHIELD
            state.promises.lock().unwrap().remove(&op); // SHIELD
            let missed = timer.is_none_or(|timer| timer_cancels().lock().unwrap().contains_key(&timer)); // SHIELD
            left += usize::from(missed); // SHIELD
            drop(work); // SHIELD
        } // SHIELD
        turn_watch::finish(state); // SHIELD
        let cut = cut_start(tc, &context, HANDLER).or_else(|| take_execution_termination(tc)); // SHIELD
        drop(guard);
        turn.end(tc); // SHIELD

        if watch.as_ref().is_some_and(|watch| watch.disarm()) {
            tc.cancel_terminate_execution(); // SHIELD
            return Err(anyhow!("the build was stopped while {HANDLER} ran")); // SHIELD
        } // SHIELD
        if let Some(cut) = cut { // SHIELD
            return Err(cut.context(format!("{HANDLER} was cut"))); // SHIELD
        } // SHIELD
        let Some(returned) = returned? else { // SHIELD
            return Ok(false);
        };
        if left > 0 {
            tracing::warn!(
                event = "app_start_left_work", // SHIELD
                script = %state.script_name, // SHIELD
                left, // SHIELD
                "isolateStart began calls or timers and did not wait for them: they are \
                 dropped, and a request that waits for one hangs" // SHIELD for lines 82-83
            ); // SHIELD
        } // SHIELD
        let Ok(promise) = returned.try_cast::<v8::Promise>() else { // SHIELD
            return Ok(true);
        };
        match promise.state() {
            v8::PromiseState::Fulfilled => Ok(true), // SHIELD
            v8::PromiseState::Rejected => {
                let reason = reject_reason(tc, promise);
                Err(anyhow!("{HANDLER} rejected: {reason}")) // SHIELD
            } // SHIELD
            v8::PromiseState::Pending => Err(anyhow!( // SHIELD
                "{HANDLER} waits for something outside the isolate. It may not use the \
                 network, storage or timers: it has to finish by itself." // SHIELD for lines 96-97
            )), // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

fn handler<'s>( // SHIELD
    tc: &mut v8::PinScope<'s, '_>,
) -> Result<Option<(v8::Local<'s, v8::Value>, v8::Local<'s, v8::Function>)>> { // SHIELD
    let cell = cell_state(tc)?; // SHIELD
    let key = v8::String::new(tc, "objectEntrypoints").unwrap(); // SHIELD
    let app = cell // SHIELD
        .get(tc, key.into()) // SHIELD
        .and_then(|exports| exports.to_object(tc)) // SHIELD
        .and_then(|exports| { // SHIELD
            let key = v8::String::new(tc, "default").unwrap();
            exports.get(tc, key.into()) // SHIELD
        }) // SHIELD
        .and_then(|app| app.to_object(tc)); // SHIELD
    let Some(app) = app else { // SHIELD
        return Ok(None);
    };
    let key = v8::String::new(tc, HANDLER).unwrap(); // SHIELD
    let Some(start) = app.get(tc, key.into()) else { // SHIELD
        return Err(anyhow!("{HANDLER} cannot be read")); // SHIELD
    }; // SHIELD
    if start.is_undefined() { // SHIELD
        return Ok(None);
    }
    let start = start // SHIELD
        .try_into()
        .map_err(|_| anyhow!("{HANDLER} is not a function"))?; // SHIELD
    Ok(Some((app.into(), start))) // SHIELD
} // SHIELD
