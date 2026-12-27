// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use super::*;

const MARGIN: Duration = Duration::from_secs(30); // SHIELD

pub(super) fn op_wf_run( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let whole = crate::engine_api::alarm_run().unwrap_or(Duration::from_secs(900)); // SHIELD
    let margin = (whole / 10).min(MARGIN); // SHIELD
    let step_ms = (whole - margin).as_secs_f64() * 1000.0; // SHIELD
    let left_ms = turn_watch::open_instance(&actor_runtime_state(scope), &cell) // SHIELD
        .and_then(|instance| instance.alarm_time_left_ms()) // SHIELD
        .map_or(step_ms, |left| left - margin.as_secs_f64() * 1000.0); // SHIELD
    let leaving = crate::pool::current_slot().is_some_and(|slot| slot.is_replaced()); // SHIELD
    let run = v8::Object::new(scope); // SHIELD
    let whole_ms = whole.as_secs_f64() * 1000.0; // SHIELD
    let entries: [(&str, v8::Local<v8::Value>); 4] = [ // SHIELD
        ("leftMs", v8::Number::new(scope, left_ms).into()), // SHIELD
        ("stepMs", v8::Number::new(scope, step_ms).into()), // SHIELD
        ("wholeMs", v8::Number::new(scope, whole_ms).into()), // SHIELD
        ("leaving", v8::Boolean::new(scope, leaving).into()), // SHIELD
    ]; // SHIELD
    for (name, value) in entries {
        let name = v8::String::new(scope, name).unwrap();
        run.set(scope, name.into(), value); // SHIELD
    }
    rv.set(run.into()); // SHIELD
}

pub(super) fn op_wf_trace( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    if !tracing::enabled!(target: "cotrace::js", tracing::Level::INFO) { // SHIELD
        return; // SHIELD
    } // SHIELD
    static BEGAN: OnceLock<Instant> = OnceLock::new(); // SHIELD
    let now_ms = BEGAN.get_or_init(Instant::now).elapsed().as_secs_f64() * 1000.0; // SHIELD
    rv.set_double(now_ms); // SHIELD
    let cell = args.get(0).to_rust_string_lossy(scope);
    let event = args.get(1).to_rust_string_lossy(scope);
    let Ok(about) = v8::Local::<v8::Object>::try_from(args.get(2)) else { // SHIELD
        return;
    };
    let text = |scope: &mut v8::PinScope, name| { // SHIELD
        about_member(scope, about, name).map(|value| value.to_rust_string_lossy(scope)) // SHIELD
    }; // SHIELD
    let number = |scope: &mut v8::PinScope, name| { // SHIELD
        about_member(scope, about, name).and_then(|value| value.number_value(scope)) // SHIELD
    }; // SHIELD
    tracing::info!(target: "cotrace::js", ev = event.as_str(), cell = cell.as_str(), // SHIELD
        dur_ms = number(scope, "begun").map(|begun| now_ms - begun), // SHIELD
        outcome = text(scope, "outcome").as_deref(), // SHIELD
        workflow = text(scope, "workflow").as_deref(), // SHIELD
        instance = text(scope, "instance").as_deref(), // SHIELD
        kind = text(scope, "kind").as_deref(), // SHIELD
        step = text(scope, "step").as_deref(), // SHIELD
        count = number(scope, "count"), // SHIELD
        attempt = number(scope, "attempt"), // SHIELD
        at_ms = number(scope, "at").map(f64::round), // SHIELD
        left_ms = number(scope, "left").map(f64::round), // SHIELD
        reason = text(scope, "reason").as_deref()); // SHIELD
} // SHIELD

fn about_member<'s>( // SHIELD
    scope: &mut v8::PinScope<'s, '_>,
    about: v8::Local<v8::Object>, // SHIELD
    name: &str,
) -> Option<v8::Local<'s, v8::Value>> {
    let name = v8::String::new(scope, name)?;
    about
        .has_own_property(scope, name.into()) // SHIELD
        .filter(|own| *own)?; // SHIELD
    about // SHIELD
        .get(scope, name.into())
        .filter(|value| !value.is_undefined())
}
