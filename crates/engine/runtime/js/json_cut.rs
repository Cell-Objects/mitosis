// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use super::*;

const PIECES_IN_A_LIMIT: usize = 64; // SHIELD

pub(super) fn piece(scope: &mut v8::PinScope) -> usize { // SHIELD
    let limit = scope.get_slot::<Arc<HeapLimitState>>().map_or(0, |state| state.limit); // SHIELD
    (limit / PIECES_IN_A_LIMIT).max(65536) // SHIELD
} // SHIELD

const QUOTE: u16 = b'"' as u16; // SHIELD
const BACKSLASH: u16 = b'\\' as u16; // SHIELD
const BLANKS: [u16; 4] = [b' ' as u16, b'\t' as u16, b'\n' as u16, b'\r' as u16]; // SHIELD

struct Open { // SHIELD
    bracket: u8, // SHIELD
    at: usize, // SHIELD
    members: usize, // SHIELD
    member: usize, // SHIELD
} // SHIELD

pub(super) fn cut<T: Copy + Into<u16>>(text: &[T], from: usize, most: usize) -> Result<Vec<usize>, usize> { // SHIELD
    let character = |at: usize| text.get(at).map_or(0, |unit| u8::try_from((*unit).into()).unwrap_or(0)); // SHIELD
    let is_blank = |at: usize| matches!(character(at), b' ' | b'\t' | b'\n' | b'\r'); // SHIELD
    let mut at = from; // SHIELD
    if from > 0 && matches!(character(from - 1), b']' | b'}') { // SHIELD
        while is_blank(at) { // SHIELD
            at += 1; // SHIELD
        } // SHIELD
        match character(at) { // SHIELD
            b',' => at += 1, // SHIELD
            b']' | b'}' => {} // SHIELD
            _ if at == text.len() => {} // SHIELD
            _ => return Err(at), // SHIELD
        } // SHIELD
    } // SHIELD
    let mut parts = vec![0]; // SHIELD
    let add_members = |parts: &mut Vec<usize>, from: usize, to: usize| { // SHIELD
        if !(from..to).all(is_blank) { // SHIELD
            parts.extend([b','.into(), from, to]); // SHIELD
        } else if character(to) == b',' || from > 0 && character(from - 1) == b',' { // SHIELD
            return Err(to); // SHIELD
        } // SHIELD
        Ok(()) // SHIELD
    }; // SHIELD
    let mut outer = Open { bracket: 0, at, members: at, member: at }; // SHIELD
    let mut open: Vec<Open> = Vec::new(); // SHIELD
    while at < text.len() { // SHIELD
        let seen = character(at); // SHIELD
        at += 1; // SHIELD
        match seen { // SHIELD
            b'"' => { // SHIELD
                loop { // SHIELD
                    let rest = text.get(at..).unwrap_or_default(); // SHIELD
                    let length = rest.iter().position(|unit| matches!((*unit).into(), QUOTE | BACKSLASH)); // SHIELD
                    at += length.map_or(rest.len(), |length| length + 1); // SHIELD
                    if length.is_none() || character(at - 1) == b'"' { // SHIELD
                        break; // SHIELD
                    } // SHIELD
                    at += 1; // SHIELD
                } // SHIELD
                continue; // SHIELD
            } // SHIELD
            b'[' | b'{' => open.push(Open { bracket: seen, at: at - 1, members: at, member: at }), // SHIELD
            b',' => open.last_mut().unwrap_or(&mut outer).member = at, // SHIELD
            b']' | b'}' => { // SHIELD
                if open.pop().is_none() { // SHIELD
                    add_members(&mut parts, outer.members, at - 1)?; // SHIELD
                    parts.extend([seen.into(), at - 1, at]); // SHIELD
                    parts[0] = at; // SHIELD
                    return Ok(parts); // SHIELD
                } // SHIELD
            } // SHIELD
            _ => continue,
        }
        if at - from >= most { // SHIELD
            break; // SHIELD
        } // SHIELD
    } // SHIELD
    at = at.min(text.len()); // SHIELD
    if at == text.len() && at > 0 && character(at - 1) == b',' { // SHIELD
        return Err(at); // SHIELD
    } // SHIELD
    for inner in open { // SHIELD
        if outer.member > outer.members { // SHIELD
            add_members(&mut parts, outer.members, outer.member - 1)?; // SHIELD
        } // SHIELD
        parts.extend([inner.bracket.into(), outer.member, inner.at]); // SHIELD
        outer = inner; // SHIELD
    } // SHIELD
    let to = if outer.member == at && at > outer.members { at - 1 } else { at }; // SHIELD
    add_members(&mut parts, outer.members, to)?; // SHIELD
    parts[0] = at; // SHIELD
    Ok(parts) // SHIELD
} // SHIELD

fn plain_names<T: Copy + Into<u16>>(text: &[T]) -> Option<Vec<u16>> { // SHIELD
    let find = |from: usize, wanted: &[u16]| { // SHIELD
        let rest = text.get(from..)?; // SHIELD
        rest.iter().position(|unit| wanted.contains(&(*unit).into())).map(|length| from + length) // SHIELD
    }; // SHIELD
    let (mut plain, mut copied, mut at) = (Vec::new(), 0, 0); // SHIELD
    while let Some(from) = find(at, &[QUOTE]) { // SHIELD
        let mut escaped = false;
        at = from + 1;
        loop {
            let Some(end) = find(at, &[QUOTE, BACKSLASH]) else { // SHIELD
                return None; // SHIELD
            }; // SHIELD
            if text[end].into() == QUOTE { // SHIELD
                at = end + 1; // SHIELD
                break; // SHIELD
            } // SHIELD
            escaped = true;
            at = end + 2;
        }
        let behind = text[at..].iter().map(|unit| (*unit).into()).find(|unit| !BLANKS.contains(unit)); // SHIELD
        if escaped && behind == Some(u16::from(b':')) { // SHIELD
            plain.extend(text[copied..from].iter().map(|unit| (*unit).into())); // SHIELD
            write_plain(&mut plain, &text[from..at]); // SHIELD
            copied = at; // SHIELD
        } // SHIELD
    } // SHIELD
    if copied == 0 { // SHIELD
        return None; // SHIELD
    } // SHIELD
    plain.extend(text[copied..].iter().map(|unit| (*unit).into())); // SHIELD
    Some(plain) // SHIELD
} // SHIELD

fn write_plain<T: Copy + Into<u16>>(plain: &mut Vec<u16>, name: &[T]) { // SHIELD
    let mut units = name.iter().map(|unit| (*unit).into()); // SHIELD
    while let Some(unit) = units.next() { // SHIELD
        if unit != BACKSLASH { // SHIELD
            plain.push(unit); // SHIELD
            continue; // SHIELD
        } // SHIELD
        let mut escape = vec![unit]; // SHIELD
        escape.extend(units.next()); // SHIELD
        let mut meant = None; // SHIELD
        if escape.ends_with(&[u16::from(b'/')]) { // SHIELD
            meant = Some(u16::from(b'/')); // SHIELD
        } else if escape.ends_with(&[u16::from(b'u')]) { // SHIELD
            let digits: Vec<u16> = units.by_ref().take(4).collect(); // SHIELD
            let digit = |unit: &u16| char::from_u32((*unit).into())?.to_digit(16); // SHIELD
            meant = digits.iter().try_fold(0, |all, unit| Some(all * 16 + digit(unit)? as u16)); // SHIELD
            escape.extend(digits); // SHIELD
        } // SHIELD
        match meant.filter(|unit| *unit >= u16::from(b' ') && ![QUOTE, BACKSLASH].contains(unit)) { // SHIELD
            Some(unit) => plain.push(unit), // SHIELD
            None => plain.extend(escape), // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn cut_for_json_js<'s>( // SHIELD
    scope: &mut v8::PinScope<'s, '_>,
    text: v8::Local<v8::String>, // SHIELD
    from: usize, // SHIELD
    most: usize, // SHIELD
) -> Option<v8::Local<'s, v8::Array>> { // SHIELD
    let cut = match v8::ValueView::new(scope, text).data() { // SHIELD
        v8::ValueViewData::OneByte(text) => cut(text, from, most), // SHIELD
        v8::ValueViewData::TwoByte(text) => cut(text, from, most), // SHIELD
    }; // SHIELD
    match cut { // SHIELD
        Ok(parts) => { // SHIELD
            let parts: Vec<_> = parts.into_iter().map(|part| v8::Number::new(scope, part as f64).into()).collect(); // SHIELD
            Some(v8::Array::new_with_elements(scope, &parts)) // SHIELD
        } // SHIELD
        Err(at) => { // SHIELD
            let words = v8::String::new(scope, &format!("Unexpected token in JSON at position {at}")).unwrap(); // SHIELD
            let error = v8::Exception::syntax_error(scope, words); // SHIELD
            scope.throw_exception(error); // SHIELD
            None // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn plain_names_for_json_js<'s>( // SHIELD
    scope: &mut v8::PinScope<'s, '_>,
    text: v8::Local<v8::String>, // SHIELD
) -> Option<v8::Local<'s, v8::String>> { // SHIELD
    let plain = match v8::ValueView::new(scope, text).data() { // SHIELD
        v8::ValueViewData::OneByte(text) => plain_names(text), // SHIELD
        v8::ValueViewData::TwoByte(text) => plain_names(text), // SHIELD
    }; // SHIELD
    v8::String::new_from_two_byte(scope, &plain?, v8::NewStringType::Normal) // SHIELD
} // SHIELD
