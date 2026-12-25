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
