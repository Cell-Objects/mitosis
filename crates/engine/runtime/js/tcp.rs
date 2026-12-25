// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use super::*;

const CLOSED: &str = "socket is closed"; // SHIELD

pub(super) fn op_tcp_connect(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    match &actor_runtime_state(scope).egress {
        EgressPolicy::Deny => {
            loader_throw(
                scope,
                "This worker is not permitted to access the internet via global functions.",
            );
        }
        EgressPolicy::Channel => { // SHIELD
            loader_throw( // SHIELD
                scope, // SHIELD
                "connect() is not supported by cellobjects-engine yet: it has no outbound TCP sockets.", // SHIELD
            );
        }
        EgressPolicy::Broker(_) => {
            loader_throw( // SHIELD
                scope, // SHIELD
                "A globalOutbound Fetcher cannot broker connect() in cellobjects.",
            );
        }
    }
}

pub(super) fn op_tcp_closed( // SHIELD
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    rv.set(rejected_promise(scope, CLOSED)); // SHIELD
}

pub(super) fn op_tcp_write(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    if view_bytes(args.get(1)).is_none() { // SHIELD
        return loader_throw(scope, "socket write needs bytes");
    }
    rv.set(rejected_promise(scope, CLOSED)); // SHIELD
} // SHIELD

pub(super) fn op_tcp_close(
    _scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
}

pub(super) fn op_tcp_starttls(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    rv.set(rejected_promise(scope, CLOSED)); // SHIELD
} // SHIELD
