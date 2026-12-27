// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

macro_rules! v8_static_strings {
    ($($ident:ident = $str:literal),* $(,)?) => {
        $(
            pub(crate) static $ident: v8::OneByteConst =
                v8::String::create_external_onebyte_const($str.as_bytes());
        )*
    };
}

v8_static_strings!(
    CELL = "__cell",
    INTERNALS = "__cellobjects",
    ENV = "env",
    URL_PROTOCOL = "protocol",
    URL_USERNAME = "username",
    URL_PASSWORD = "password",
    URL_HOST = "host",
    URL_PORT = "port",
    URL_PATHNAME = "pathname",
    URL_SEARCH = "search",
    URL_HASH = "hash",
    URL_HREF = "href",
);

pub(super) fn text<'s>( // SHIELD
    scope: &mut v8::PinScope<'s, '_>,
    text: &str,
) -> Option<v8::Local<'s, v8::String>> { // SHIELD
    let string = v8::String::new(scope, text); // SHIELD
    if string.is_none() { // SHIELD
        let error = too_long(scope); // SHIELD
        scope.throw_exception(error); // SHIELD
    } // SHIELD
    string // SHIELD
} // SHIELD

pub(super) fn too_long<'s>(scope: &mut v8::PinScope<'s, '_>) -> v8::Local<'s, v8::Value> { // SHIELD
    let words = v8::String::new(scope, "Invalid string length").unwrap(); // SHIELD
    v8::Exception::range_error(scope, words) // SHIELD
} // SHIELD

pub(super) fn answer(scope: &mut v8::PinScope, mut rv: v8::ReturnValue<v8::Value>, answer: &str) { // SHIELD
    if let Some(string) = text(scope, answer) { // SHIELD
        rv.set(string.into()); // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn words<'s>(scope: &mut v8::PinScope<'s, '_>, words: &str) -> v8::Local<'s, v8::String> { // SHIELD
    v8::String::new(scope, words).unwrap_or_else(|| { // SHIELD
        let beginning = &words[..words.floor_char_boundary(1024)]; // SHIELD
        v8::String::new(scope, beginning).unwrap() // SHIELD
    }) // SHIELD
} // SHIELD

pub(crate) fn key<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    constant: &'static v8::OneByteConst,
) -> v8::Local<'s, v8::String> {
    v8::String::new_from_onebyte_const(scope, constant).expect("static key string")
}

pub(super) fn source<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    constant: &'static v8::OneByteConst,
) -> v8::Local<'s, v8::String> {
    v8::String::new_from_onebyte_const(scope, constant).expect("static JavaScript source")
}
