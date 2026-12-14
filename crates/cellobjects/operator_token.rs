// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified by Ryuz Corp (Cello): operator token for the internal listener.
// This file is new, adapted from Cello's operator_token.rs (Cello 0013;
// Copyright 2026 Ryuz Corp., Apache-2.0, based on celld). Changes from Cello:
// the variable is CELLOBJECTS_OPERATOR_TOKEN (Cello's is CELLO_OPERATOR_TOKEN);
// `from_os` is split out of `from_env` so a non-UTF-8 value is testable;
// `admit` drops the header once it verified; `refusal_reason` names the
// variable on a 401; `RefusalWindow` for the node's refusal report; more
// tests, including a source scan that every peer client attaches the token
// and skips proxies.

//! The operator token: one shared bearer credential for the internal listener.
//!
//! The internal listener serves the peer protocol and the operator API, and
//! its security model assumes a trusted private network. A host that cannot
//! give tenant code a network without a route to that listener sets
//! `CELLOBJECTS_OPERATOR_TOKEN` to the same value on every node of the fleet, and
//! every internal route then requires `Authorization: Bearer <token>`.
//! There are no exempt routes: liveness and readiness probes use the public
//! listener's `/.well-known/cellobjects/health`, which this token does not guard.
//!
//! An absent variable selects today's behavior: the internal listener stays
//! open and every client sends no bearer header, so a fleet that never sets
//! the variable interoperates with nodes that do not know it. An empty value
//! refuses to start (or fails the command that reads it) instead of running
//! a node the operator believes is guarded.
//!
//! The token is compared in constant time and is never logged. Every
//! in-tree client of the internal listener — peer forwarding, handoff,
//! abort, the log tier, the signed probe, the operator CLIs, and the `dev`
//! supervisor's shutdown — attaches it through [`authenticate`].

use anyhow::{anyhow, Context};
use subtle::ConstantTimeEq;

/// The environment variable that carries the fleet's operator token.
pub const ENV_VAR: &str = "CELLOBJECTS_OPERATOR_TOKEN";

/// A parsed operator token. The bearer form is validated once, at parse, so
/// attaching it to a request cannot fail and a token that could never match
/// (line breaks, DEL) refuses the boot with the reason instead of serving
/// a node no caller can authenticate to.
#[derive(Clone)]
pub struct OperatorToken {
    bearer: reqwest::header::HeaderValue,
}

impl std::fmt::Debug for OperatorToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OperatorToken(<redacted>)")
    }
}

impl OperatorToken {
    /// Whether `headers` presents this token as `Authorization: Bearer
    /// <token>`, compared in constant time. The scheme match is exact:
    /// only this one spelling authenticates. When a request carries more
    /// than one `Authorization` header, the first one decides.
    pub fn verify(&self, headers: &axum::http::HeaderMap) -> bool {
        let Some(presented) = headers.get(axum::http::header::AUTHORIZATION) else {
            return false;
        };
        bool::from(presented.as_bytes().ct_eq(self.bearer.as_bytes()))
    }

    /// [`verify`](Self::verify), and on success remove every `Authorization`
    /// header, so no route behind the gate sees the token: `/do/` copies the
    /// request's headers into the Durable Object's request (a DO
    /// could keep the token and call the internal listener with it). On a
    /// refusal the headers are left as they came.
    pub fn admit(&self, headers: &mut axum::http::HeaderMap) -> bool {
        if !self.verify(headers) {
            return false;
        }
        headers.remove(axum::http::header::AUTHORIZATION);
        true
    }

    fn header_value(&self) -> reqwest::header::HeaderValue {
        self.bearer.clone()
    }
}

/// Why a peer answered 401, when the answer is the operator gate's own
/// (`WWW-Authenticate: Bearer`; the peer-HMAC refusal carries no such
/// header): the token is missing here, or this side holds another one.
/// `sent` is whether this request carried a token. `None` for any other
/// answer. The text names the variable, never a value.
pub fn refusal_reason(status: u16, headers: &axum::http::HeaderMap, sent: bool) -> Option<String> {
    if status != 401
        || !headers
            .get(axum::http::header::WWW_AUTHENTICATE)
            .is_some_and(|value| value.as_bytes() == b"Bearer")
    {
        return None;
    }
    Some(if sent {
        format!("the node refused this {ENV_VAR}: it holds a different one")
    } else {
        format!("the node requires {ENV_VAR}, which is not set here")
    })
}

/// How many distinct requests a refusal report names.
pub const REFUSAL_SAMPLES: usize = 5;
/// How much of a refused request's path a report keeps.
pub const REFUSAL_PATH_CHARS: usize = 120;

/// The refusals a node saw since its last report.
/// The gate records each one; a ticker takes the window every few seconds
/// and reports it, so the tail of a burst is never left unreported. A report
/// names up to [`REFUSAL_SAMPLES`] distinct requests with how many times
/// each came, and counts the refusals it does not name, so a request hidden
/// behind five others still shows up in the numbers. Paths only, never a
/// query or a header value.
#[derive(Debug, Default)]
pub struct RefusalWindow {
    refused: u64,
    total: u64,
    samples: Vec<(String, u64)>,
    unnamed: u64,
}

/// One report taken from a [`RefusalWindow`].
#[derive(Debug, PartialEq, Eq)]
pub struct RefusalReport {
    /// Refused since the previous report.
    pub refused: u64,
    /// Refused since the node started.
    pub total: u64,
    /// Up to [`REFUSAL_SAMPLES`] distinct `METHOD path (no|a wrong
    /// Authorization)`, each with how many times it was refused.
    pub samples: Vec<(String, u64)>,
    /// Refusals of requests not among `samples`.
    pub unnamed: u64,
}

impl RefusalReport {
    /// `GET /state (no Authorization) x6; POST /shutdown (no Authorization) x1;
    /// 4 more not named`.
    pub fn describe(&self) -> String {
        let mut parts: Vec<String> = self
            .samples
            .iter()
            .map(|(sample, count)| format!("{sample} x{count}"))
            .collect();
        if self.unnamed > 0 {
            parts.push(format!("{} more not named", self.unnamed));
        }
        parts.join("; ")
    }
}

impl RefusalWindow {
    pub const fn new() -> Self {
        Self {
            refused: 0,
            total: 0,
            samples: Vec::new(),
            unnamed: 0,
        }
    }

    pub fn record(&mut self, method: &str, path: &str, presented: bool) {
        self.refused = self.refused.saturating_add(1);
        self.total = self.total.saturating_add(1);
        let path: String = path.chars().take(REFUSAL_PATH_CHARS).collect();
        let header = if presented {
            "a wrong Authorization"
        } else {
            "no Authorization"
        };
        let sample = format!("{method} {path} ({header})");
        if let Some((_, count)) = self.samples.iter_mut().find(|(seen, _)| *seen == sample) {
            *count = count.saturating_add(1);
        } else if self.samples.len() < REFUSAL_SAMPLES {
            self.samples.push((sample, 1));
        } else {
            self.unnamed = self.unnamed.saturating_add(1);
        }
    }

    /// The refusals since the last report, or `None` when there were none.
    pub fn take(&mut self) -> Option<RefusalReport> {
        if self.refused == 0 {
            return None;
        }
        let report = RefusalReport {
            refused: self.refused,
            total: self.total,
            samples: std::mem::take(&mut self.samples),
            unnamed: std::mem::take(&mut self.unnamed),
        };
        self.refused = 0;
        Some(report)
    }
}

/// Parse one configured value. `None` is the unset variable: no token.
/// Pure so tests can cover every shape without touching the process
/// environment.
pub fn parse(value: Option<&str>) -> anyhow::Result<Option<OperatorToken>> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_empty() {
        return Err(anyhow!(
            "{ENV_VAR} is set but empty; unset it for an open internal listener or set a token"
        ));
    }
    // HTTP drops whitespace around a header value on receipt, so a token
    // that starts or ends with a space or tab can never be presented back
    // intact: the node would boot and refuse every caller.
    if value.starts_with([' ', '\t']) || value.ends_with([' ', '\t']) {
        return Err(anyhow!(
            "{ENV_VAR} starts or ends with whitespace, which an Authorization header drops"
        ));
    }
    let bearer = format!("Bearer {value}");
    let bearer = reqwest::header::HeaderValue::from_str(&bearer)
        .with_context(|| format!("{ENV_VAR} cannot travel in an Authorization header"))?;
    Ok(Some(OperatorToken { bearer }))
}

/// Parse the variable as the process environment holds it: absent, or a
/// value that must be UTF-8.
pub fn from_os(value: Option<std::ffi::OsString>) -> anyhow::Result<Option<OperatorToken>> {
    let Some(value) = value else {
        return Ok(None);
    };
    let value = value
        .into_string()
        .map_err(|_| anyhow!("{ENV_VAR} must be UTF-8"))?;
    parse(Some(&value))
}

/// Read the token from the environment: the one reader every client and the
/// node startup share, so all of them agree on what refuses and what opens.
pub fn from_env() -> anyhow::Result<Option<OperatorToken>> {
    from_os(std::env::var_os(ENV_VAR))
}

/// Attach the environment's token to an internal-listener request, when one
/// is configured. Every in-tree client of the internal listener calls this,
/// so a fleet that sets the variable keeps working without per-caller flags.
pub fn authenticate(builder: reqwest::RequestBuilder) -> anyhow::Result<reqwest::RequestBuilder> {
    Ok(authenticate_with(from_env()?.as_ref(), builder))
}

/// Attach one already-read token. Pure so tests can prove the header without
/// touching the process environment.
pub fn authenticate_with(
    token: Option<&OperatorToken>,
    builder: reqwest::RequestBuilder,
) -> reqwest::RequestBuilder {
    match token {
        Some(token) => builder.header(reqwest::header::AUTHORIZATION, token.header_value()),
        None => builder,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(authorization: Option<&str>) -> axum::http::HeaderMap {
        let mut headers = axum::http::HeaderMap::new();
        if let Some(value) = authorization {
            headers.insert(
                axum::http::header::AUTHORIZATION,
                axum::http::HeaderValue::from_str(value).expect("test header"),
            );
        }
        headers
    }

    fn token(value: &str) -> OperatorToken {
        parse(Some(value)).expect("parse").expect("token")
    }

    #[test]
    fn absent_token_is_no_token() {
        assert!(parse(None).expect("parse").is_none());
        assert!(from_os(None).expect("from_os").is_none());
    }

    #[test]
    fn empty_token_refuses() {
        let error = parse(Some("")).expect_err("empty must refuse");
        assert!(
            error.to_string().contains(ENV_VAR),
            "the refusal names the variable: {error}"
        );
        let error = from_os(Some("".into())).expect_err("empty must refuse");
        assert!(error.to_string().contains(ENV_VAR), "{error}");
    }

    #[test]
    fn surrounding_whitespace_refuses() {
        for value in [
            "token ",
            " token",
            "token\t",
            "\ttoken",
            " ",
            "\t",
            "  token  ",
        ] {
            let error = parse(Some(value)).expect_err("surrounding whitespace must refuse");
            assert!(error.to_string().contains(ENV_VAR), "{value:?}: {error}");
        }
        assert!(parse(Some("to ken"))
            .expect("inner space travels")
            .is_some());
    }

    #[test]
    fn unshippable_token_refuses() {
        // What cannot travel in a header can never be presented back, so a
        // node configured with it would lock every caller out: refuse the
        // boot with the reason instead.
        for value in [
            "trailing\n",
            "carriage\rreturn",
            "del\x7f",
            "nul\0byte",
            "line\nbreak",
            "bell\x07",
        ] {
            let error = parse(Some(value)).expect_err("must refuse");
            assert!(
                error.to_string().contains(ENV_VAR),
                "the refusal names the variable for {value:?}: {error}"
            );
        }
    }

    #[test]
    fn refusals_never_carry_the_value() {
        // A refusal is printed on the terminal and in the node journal; the
        // value is a credential even when it is malformed.
        for value in [
            "secret-one\n",
            "secret-two\x7f",
            " secret-three",
            "secret-four\t",
        ] {
            let error = parse(Some(value)).expect_err("must refuse");
            let rendered = format!("{error:#}");
            let core = value.trim_matches(|c: char| c.is_whitespace() || c.is_control());
            assert!(
                !rendered.contains(core),
                "the refusal leaks {core:?}: {rendered}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_token_refuses() {
        use std::os::unix::ffi::OsStringExt;
        let error = from_os(Some(std::ffi::OsString::from_vec(vec![b'a', 0xff, b'b'])))
            .expect_err("non-UTF-8 must refuse");
        assert!(error.to_string().contains("UTF-8"), "{error}");
        assert!(error.to_string().contains(ENV_VAR), "{error}");
    }

    #[test]
    fn shippable_token_parses() {
        // Spaces, tab, and obs-text survive the header round trip
        // byte-identical, and the comparison is exact, so these
        // authenticate. The refusal above stays narrow: only what cannot
        // ship refuses.
        for value in [
            "has space",
            "tab\there",
            "ünïcodé",
            "a",
            "x".repeat(4096).as_str(),
        ] {
            assert!(
                parse(Some(value)).expect("parse").is_some(),
                "must accept {value:?}"
            );
        }
    }

    #[test]
    fn right_token_verifies() {
        let token = token("fleet-secret");
        assert!(token.verify(&headers(Some("Bearer fleet-secret"))));
    }

    #[test]
    fn wrong_token_does_not_verify() {
        let token = token("fleet-secret");
        for presented in [
            None,
            Some(""),
            Some("Bearer wrong"),
            Some("Bearer fleet-secret "),
            Some("Bearer fleet-secre"),
            Some("Bearer fleet-secretx"),
            Some("Bearer"),
            Some("Bearer "),
            // no scheme at all: the bare token
            Some("fleet-secret"),
            // the scheme spelled any other way
            Some("Basic ZmxlZXQtc2VjcmV0"),
            Some("bearer fleet-secret"),
            Some("BEARER fleet-secret"),
            Some("Bearer: fleet-secret"),
            Some("Token fleet-secret"),
            // extra or missing spaces
            Some("Bearer  fleet-secret"),
            Some(" Bearer fleet-secret"),
            Some("Bearerfleet-secret"),
            Some("Bearer\tfleet-secret"),
            // the token twice, or a prefix of the header
            Some("Bearer fleet-secret fleet-secret"),
            Some("Bearer fleet-secret,Bearer fleet-secret"),
            Some("Bearer fleet-"),
        ] {
            assert!(
                !token.verify(&headers(presented)),
                "must reject {presented:?}"
            );
        }
    }

    #[test]
    fn first_authorization_header_decides() {
        // Several Authorization headers: only the first counts. A caller
        // without the token gains nothing by adding the right one after a
        // wrong one, and the in-tree clients send exactly one.
        let token = token("fleet-secret");
        let mut right_then_wrong = axum::http::HeaderMap::new();
        right_then_wrong.append(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_static("Bearer fleet-secret"),
        );
        right_then_wrong.append(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_static("Bearer wrong"),
        );
        assert!(token.verify(&right_then_wrong));
        let mut wrong_then_right = axum::http::HeaderMap::new();
        wrong_then_right.append(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_static("Bearer wrong"),
        );
        wrong_then_right.append(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_static("Bearer fleet-secret"),
        );
        assert!(!token.verify(&wrong_then_right));
    }

    #[test]
    fn huge_header_does_not_verify() {
        let token = token("fleet-secret");
        let mut huge = String::from("Bearer fleet-secret");
        huge.push_str(&"x".repeat(1 << 20));
        assert!(!token.verify(&headers(Some(&huge))));
        // and a huge token verifies only against itself
        let long = "y".repeat(64 * 1024);
        let token = super::parse(Some(&long)).expect("parse").expect("token");
        assert!(token.verify(&headers(Some(&format!("Bearer {long}")))));
        assert!(!token.verify(&headers(Some(&format!("Bearer {long}y")))));
        assert!(!token.verify(&headers(Some(&format!("Bearer {}", &long[1..])))));
    }

    #[test]
    fn non_ascii_token_round_trips_through_the_client_header() {
        // The client sends the token's UTF-8 bytes as obs-text; the gate
        // compares bytes, so the value the client sends verifies.
        let token = token("ünïcodé");
        let request = authenticate_with(
            Some(&token),
            reqwest::Client::new().get("http://127.0.0.1:9/state"),
        )
        .build()
        .expect("build");
        let mut received = axum::http::HeaderMap::new();
        received.insert(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_bytes(
                request
                    .headers()
                    .get(reqwest::header::AUTHORIZATION)
                    .expect("header")
                    .as_bytes(),
            )
            .expect("bytes"),
        );
        assert!(token.verify(&received));
        assert!(!token.verify(&headers(Some("Bearer unicode"))));
    }

    #[test]
    fn debug_redacts_the_token() {
        let token = token("fleet-secret");
        let rendered = format!("{token:?}");
        assert!(!rendered.contains("fleet-secret"), "leaks: {rendered}");
        assert!(rendered.contains("redacted"), "unmarked: {rendered}");
        let rendered = format!("{:?}", Some(token));
        assert!(!rendered.contains("fleet-secret"), "leaks: {rendered}");
    }

    #[test]
    fn authenticate_with_injects_the_bearer_header() {
        let token = token("fleet-secret");
        let request = authenticate_with(
            Some(&token),
            reqwest::Client::new().get("http://127.0.0.1:9/state"),
        )
        .build()
        .expect("build");
        assert_eq!(
            request.headers().get(reqwest::header::AUTHORIZATION),
            Some(&reqwest::header::HeaderValue::from_static(
                "Bearer fleet-secret"
            )),
            "the peer client must send the token"
        );
        assert_eq!(
            request
                .headers()
                .get_all(reqwest::header::AUTHORIZATION)
                .iter()
                .count(),
            1,
            "exactly one Authorization header"
        );
    }

    #[test]
    fn authenticate_with_without_a_token_sends_no_header() {
        let request =
            authenticate_with(None, reqwest::Client::new().get("http://127.0.0.1:9/state"))
                .build()
                .expect("build");
        assert!(
            !request
                .headers()
                .contains_key(reqwest::header::AUTHORIZATION),
            "an unset variable keeps today's behavior"
        );
    }

    #[test]
    fn admit_strips_the_header_it_accepted() {
        // Once the gate accepted the token no route may see it;
        // /do/ copies every header into the Durable Object's request.
        let token = token("fleet-secret");
        let mut accepted = headers(Some("Bearer fleet-secret"));
        accepted.insert("x-other", axum::http::HeaderValue::from_static("kept"));
        assert!(token.admit(&mut accepted));
        assert!(accepted.get(axum::http::header::AUTHORIZATION).is_none());
        assert_eq!(
            accepted.get("x-other").map(|v| v.as_bytes()),
            Some(&b"kept"[..])
        );
        // a second Authorization header goes too (remove drops every value)
        let mut two = axum::http::HeaderMap::new();
        two.append(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_static("Bearer fleet-secret"),
        );
        two.append(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_static("Basic other"),
        );
        assert!(token.admit(&mut two));
        assert_eq!(
            two.get_all(axum::http::header::AUTHORIZATION)
                .iter()
                .count(),
            0
        );
        // a refusal leaves the request as it came
        let mut refused = headers(Some("Bearer wrong"));
        assert!(!token.admit(&mut refused));
        assert_eq!(
            refused
                .get(axum::http::header::AUTHORIZATION)
                .map(|v| v.as_bytes()),
            Some(&b"Bearer wrong"[..])
        );
        let mut none = headers(None);
        assert!(!token.admit(&mut none));
    }

    #[test]
    fn refusal_reason_names_the_variable_only_for_the_gates_401() {
        let mut gate = axum::http::HeaderMap::new();
        gate.insert(
            axum::http::header::WWW_AUTHENTICATE,
            axum::http::HeaderValue::from_static("Bearer"),
        );
        let missing = refusal_reason(401, &gate, false).expect("gate 401");
        assert!(
            missing.contains(ENV_VAR) && missing.contains("not set here"),
            "{missing}"
        );
        let differs = refusal_reason(401, &gate, true).expect("gate 401");
        assert!(
            differs.contains(ENV_VAR) && differs.contains("different"),
            "{differs}"
        );
        // the peer-HMAC refusal (no WWW-Authenticate) and other statuses: None
        assert_eq!(
            refusal_reason(401, &axum::http::HeaderMap::new(), true),
            None
        );
        assert_eq!(refusal_reason(403, &gate, true), None);
        assert_eq!(refusal_reason(200, &gate, false), None);
        let mut basic = axum::http::HeaderMap::new();
        basic.insert(
            axum::http::header::WWW_AUTHENTICATE,
            axum::http::HeaderValue::from_static("Basic realm=x"),
        );
        assert_eq!(refusal_reason(401, &basic, true), None);
    }

    #[test]
    fn refusal_window_reports_a_whole_burst_once() {
        // 24 refusals in one burst are reported as 24, naming up
        // to five distinct requests with their counts and counting the rest;
        // nothing is left for a later refusal to carry, and an empty window
        // reports nothing.
        let mut window = RefusalWindow::new();
        assert_eq!(window.take(), None);
        for _ in 0..10 {
            window.record("GET", "/state", false);
        }
        window.record("POST", "/shutdown", false);
        window.record("GET", "/evict/Counter:abc", true);
        for i in 0..12 {
            window.record("GET", &format!("/x{i}"), false);
        }
        let report = window.take().expect("a report");
        assert_eq!(report.refused, 24);
        assert_eq!(report.total, 24);
        assert_eq!(report.samples.len(), REFUSAL_SAMPLES);
        assert_eq!(
            report.samples[0],
            ("GET /state (no Authorization)".to_string(), 10)
        );
        assert_eq!(
            report.samples[1],
            ("POST /shutdown (no Authorization)".to_string(), 1)
        );
        assert_eq!(
            report.samples[2],
            (
                "GET /evict/Counter:abc (a wrong Authorization)".to_string(),
                1
            )
        );
        assert_eq!(report.unnamed, 10, "/x2../x11 are counted, not named");
        let named: u64 = report.samples.iter().map(|(_, count)| count).sum();
        assert_eq!(
            named + report.unnamed,
            report.refused,
            "every refusal is in the numbers"
        );
        assert_eq!(
            report.describe(),
            "GET /state (no Authorization) x10; POST /shutdown (no Authorization) x1; \
             GET /evict/Counter:abc (a wrong Authorization) x1; GET /x0 (no Authorization) x1; \
             GET /x1 (no Authorization) x1; 10 more not named"
        );
        assert_eq!(window.take(), None, "the window is empty after a report");
        window.record("GET", &"y".repeat(500), false);
        let report = window.take().expect("a report");
        assert_eq!(
            (report.refused, report.total, report.unnamed),
            (1, 25, 0),
            "the total keeps counting"
        );
        assert_eq!(
            report.samples[0].0,
            format!("GET {} (no Authorization)", "y".repeat(REFUSAL_PATH_CHARS))
        );
    }

    /// By source scan (no running node needed): every
    /// request this crate signs for a peer (PeerAuth::sign, which takes the
    /// HTTP method as a string literal) also gets the operator token within a
    /// few lines; every reqwest client built in a file that signs peer
    /// requests (and in fleet.rs, dev.rs) skips environment proxies; the
    /// internal router and the recovery surface call the gate before any
    /// route; and the node reads the token before it binds the internal
    /// listener. A rebase that adds a peer client without the token, or
    /// moves a route ahead of the gate, fails here instead of in production.
    #[test]
    #[allow(clippy::disallowed_methods)] // a test reading this crate's own sources
    fn every_peer_client_carries_the_token_and_the_gate_comes_first() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut files = Vec::new();
        let mut pending = vec![dir.to_path_buf()];
        while let Some(next) = pending.pop() {
            for entry in std::fs::read_dir(&next).expect("read the crate dir") {
                let path = entry.expect("dir entry").path();
                if path.is_dir() {
                    if !path.ends_with("tests") && !path.ends_with("testdata") {
                        pending.push(path);
                    }
                } else if path.extension().is_some_and(|e| e == "rs")
                    && !path.ends_with("operator_token.rs")
                {
                    files.push(path);
                }
            }
        }
        let methods = ["\"GET\"", "\"POST\"", "\"PUT\"", "\"DELETE\""];
        let mut signed_sites = 0;
        let mut signing_files = Vec::new();
        let mut missing = Vec::new();
        for file in &files {
            let text = std::fs::read_to_string(file).expect("read a source file");
            let lines: Vec<&str> = text.lines().collect();
            let mut signs_here = false;
            for (i, line) in lines.iter().enumerate() {
                if !line.contains(".sign(") || line.contains("fn sign(") {
                    continue;
                }
                let call = lines[i..lines.len().min(i + 8)].join("\n");
                if !methods.iter().any(|m| call.contains(m)) {
                    continue; // a crypto key's sign(), not a peer request
                }
                signs_here = true;
                signed_sites += 1;
                let after = lines[i..lines.len().min(i + 16)].join("\n");
                if !after.contains("operator_token::authenticate") {
                    missing.push(format!("{}:{}", file.display(), i + 1));
                }
            }
            if signs_here {
                signing_files.push(file.clone());
            }
        }
        assert!(
            signed_sites >= 7,
            "the scan found only {signed_sites} signed peer requests"
        );
        assert!(
            missing.is_empty(),
            "signed peer requests without the operator token: {missing:?}"
        );

        // No token-carrying client may follow http_proxy / ALL_PROXY.
        let mut proxied = Vec::new();
        let mut client_files = signing_files.clone();
        client_files.push(dir.join("fleet.rs"));
        client_files.push(dir.join("dev.rs"));
        for file in &client_files {
            let text = std::fs::read_to_string(file).expect("read a source file");
            for (at, _) in text.match_indices("Client::builder()") {
                let rest = &text[at..];
                let chain = &rest[..rest
                    .find(".build()")
                    .expect("a builder chain ends in build()")];
                if !chain.contains(".no_proxy()") {
                    let line = text[..at].lines().count();
                    proxied.push(format!("{}:{line}", file.display()));
                }
            }
            assert!(
                !text.contains("reqwest::Client::new()"),
                "{}: a reqwest::Client::new() follows the environment's proxy",
                file.display()
            );
        }
        assert!(
            proxied.is_empty(),
            "internal clients that follow environment proxies: {proxied:?}"
        );
        // The one unsigned internal client: `cellobjects dev`'s POST /shutdown.
        let dev = std::fs::read_to_string(dir.join("dev.rs")).expect("read dev.rs");
        let shutdown = dev
            .find("/shutdown?handoff=preserve")
            .expect("dev's shutdown request");
        let line_end = dev[shutdown..].find('\n').expect("a line end") + shutdown;
        let next = &dev[line_end..];
        let window = &next[..next
            .char_indices()
            .filter(|(_, c)| *c == '\n')
            .nth(2)
            .map_or(next.len(), |(i, _)| i)];
        assert!(
            window.contains("operator_token::authenticate"),
            "cellobjects dev's /shutdown must carry the operator token"
        );

        // The gate comes first on the internal router and on the recovery
        // surface, and the node reads the token before binding.
        let main = std::fs::read_to_string(dir.join("main.rs")).expect("read main.rs");
        let router = &main[main
            .find("async fn handle_internal(")
            .expect("handle_internal")..];
        let first_route = router
            .find("let path = request.uri().path()")
            .expect("the router reads the path");
        assert!(
            router[..first_route].contains("operator_gate(&app, request.headers_mut())"),
            "handle_internal must call the gate before it reads the path"
        );
        let recovery = &main[main
            .find("HttpSurface::Recovery => {")
            .expect("the recovery surface")..];
        let seal = recovery
            .find("\"/peer/log/seal\"")
            .expect("the recovery routes");
        assert!(
            recovery[..seal].contains("operator_gate("),
            "the recovery surface must call the gate first"
        );
        assert!(
            main.contains("token.admit(headers)"),
            "the gate must strip the header it accepted"
        );
        let run = main
            .find("Action::Run(settings) => settings,")
            .expect("the node's start");
        let read = main[run..]
            .find("cellobjects::operator_token::from_env()?")
            .expect("the start reads the token");
        let bind = main[run..]
            .find("bind_internal_listener(")
            .expect("the start binds the internal listener");
        assert!(
            read < bind,
            "the token must be read before the internal listener binds"
        );
    }
}
