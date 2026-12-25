(function () {
    const _atob = $$atob;
    const _btoa = $$btoa;

    globalThis.atob = {
        atob(s) {
            if (arguments.length === 0) {
                throw new TypeError(
                    "Failed to execute 'atob': 1 argument required, but only 0 present.",
                );
            }
            s = `${s}`;
            try {
                return _atob(s);
            } catch (e) {
                throw new DOMException(
                    e && e.message
                        ? String(e.message)
                        : "atob: invalid base64",
                    "InvalidCharacterError",
                );
            }
        },
    }.atob;

    globalThis.btoa = {
        btoa(s) {
            if (arguments.length === 0) {
                throw new TypeError(
                    "Failed to execute 'btoa': 1 argument required, but only 0 present.",
                );
            }
            s = `${s}`;
            for (let i = 0; i < s.length; i++) {
                if (s.charCodeAt(i) > 0xff) {
                    throw new DOMException(
                        "String contains a code point > U+00FF",
                        "InvalidCharacterError",
                    );
                }
            }
            return _btoa(s);
        },
    }.btoa;
})();
