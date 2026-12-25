// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use super::*;

const NO_CONTAINER: &str = "this Durable Object has no container"; // SHIELD
const PROCESS_CLOSED: &str = "the process is closed"; // SHIELD

pub(super) fn op_container_running(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    rv.set(v8::Boolean::new(scope, false).into()); // SHIELD
}

pub(super) fn op_container_address(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    loader_throw(scope, NO_CONTAINER); // SHIELD
} // SHIELD

pub(super) fn op_container_no_container( // SHIELD
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    rv.set(rejected_promise(scope, NO_CONTAINER)); // SHIELD
} // SHIELD

pub(super) fn op_container_process_closed( // SHIELD
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    rv.set(rejected_promise(scope, PROCESS_CLOSED)); // SHIELD
} // SHIELD

pub(super) fn op_container_exec_drop(
    _scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
}
