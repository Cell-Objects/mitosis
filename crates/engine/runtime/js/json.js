// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

const __jsonParse = JSON.parse; // SHIELD
const __jsonPiece = __json_piece(); // SHIELD
const __apply = Reflect.apply; // SHIELD
const __arrayConcat = Array.prototype.concat; // SHIELD
const __objectKeys = Object.keys; // SHIELD
const __ObjectPrototype = Object.prototype; // SHIELD
const __setPrototypeOf = Object.setPrototypeOf; // SHIELD
const __stringSlice = String.prototype.slice; // SHIELD
const __stringIncludes = String.prototype.includes; // SHIELD
const __RangeError = RangeError; // SHIELD
const __SyntaxError = SyntaxError; // SHIELD

const __parseText = (text, reviver) => { // SHIELD
  const plain = __apply(__stringIncludes, text, ["\\"]) ? __json_plain_names(text) : undefined; // SHIELD
  if (plain === undefined) return __jsonParse(text, reviver); // SHIELD
  try { // SHIELD
    return __jsonParse(plain, reviver); // SHIELD
  } catch (error) {
    __jsonParse(text); // SHIELD
    throw error; // SHIELD
  } // SHIELD
}; // SHIELD

const __bare = (value) => __setPrototypeOf(value, null); // SHIELD

const __openJson = (isObject, above, name) => // SHIELD
  ({ isObject, above, name, made: __bare(isObject ? {} : []) }); // SHIELD

const __addToJson = ({ isObject, made }, members) => { // SHIELD
  if (!isObject) { // SHIELD
    made[made.length] = __bare(members); // SHIELD
    return; // SHIELD
  } // SHIELD
  const names = __objectKeys(members); // SHIELD
  for (let i = 0; i < names.length; i++) made[names[i]] = members[names[i]]; // SHIELD
}; // SHIELD

const __closeJson = ({ isObject, made }) => // SHIELD
  isObject // SHIELD
    ? __setPrototypeOf(made, __ObjectPrototype) // SHIELD
    : __apply(__arrayConcat, __bare([]), made); // SHIELD

const __parseInPieces = (text) => { // SHIELD
  let open = __openJson(false, null); // SHIELD
  const valueOf = (from, to, more) => { // SHIELD
    const members = __apply(__stringSlice, text, [from, to]); // SHIELD
    try { // SHIELD
      return __parseText(open.isObject ? `{${members}${more}}` : `[${members}${more}]`); // SHIELD
    } catch (error) {
      throw new __SyntaxError(`${error.message} (in the piece of the text from character ${from} on)`); // SHIELD
    } // SHIELD
  }; // SHIELD
  let next = 0; // SHIELD
  while (next < text.length) { // SHIELD
    const parts = __json_cut(text, next); // SHIELD
    next = parts[0]; // SHIELD
    for (let i = 1; i < parts.length; i += 3) { // SHIELD
      const from = parts[i + 1], to = parts[i + 2]; // SHIELD
      switch (parts[i]) { // SHIELD
        case 44: // SHIELD
          __addToJson(open, valueOf(from, to, "")); // SHIELD
          break; // SHIELD
        case 91: // SHIELD
        case 123: { // SHIELD
          const before = valueOf(from, to, "[]"); // SHIELD
          const name = open.isObject ? __objectKeys(before)[0] : undefined; // SHIELD
          open = __openJson(parts[i] === 123, open, name); // SHIELD
          break; // SHIELD
        } // SHIELD
        default: { // SHIELD
          const { above, name } = open; // SHIELD
          if (above === null || open.isObject !== (parts[i] === 125)) // SHIELD
            throw new __SyntaxError(`Unexpected token in JSON at position ${from}`); // SHIELD
          const value = __closeJson(open); // SHIELD
          if (above.isObject) above.made[name] = value; // SHIELD
          else __addToJson(above, [value]); // SHIELD
          open = above; // SHIELD
        } // SHIELD
      } // SHIELD
    } // SHIELD
  } // SHIELD
  const values = open.above === null ? __closeJson(open) : []; // SHIELD
  if (values.length !== 1) throw new __SyntaxError("The text is not one whole JSON value"); // SHIELD
  return values[0]; // SHIELD
}; // SHIELD

const __reviveJson = (value, reviver) => { // SHIELD
  let holder, revived, done = false; // SHIELD
  __jsonParse('{"0":0,"":0}', function (name, member, context) { // SHIELD
    if (done) return; // SHIELD
    if (holder === undefined) {
      holder = this; // SHIELD
      holder[""] = value; // SHIELD
      return; // SHIELD
    } // SHIELD
    if (member === null || typeof member !== "object" && typeof member !== "function") context = { // SHIELD
      get source() { // SHIELD
        throw new __RangeError(`JSON.parse has no context.source for a text of more than ${__jsonPiece} characters`); // SHIELD
      }, // SHIELD
    }; // SHIELD
    const result = __apply(reviver, this, [name, member, context]); // SHIELD
    if (this === holder) { // SHIELD
      revived = result; // SHIELD
      done = true; // SHIELD
    } // SHIELD
    return result;
  });
  return revived; // SHIELD
}; // SHIELD

JSON.parse = { // SHIELD
  parse(text, reviver) { // SHIELD
    const source = `${text}`; // SHIELD
    if (source.length <= __jsonPiece) return __parseText(source, reviver); // SHIELD
    const value = __parseInPieces(source); // SHIELD
    return typeof reviver === "function" ? __reviveJson(value, reviver) : value; // SHIELD
  }, // SHIELD
}.parse; // SHIELD
