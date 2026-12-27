// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

(() => {
  "use strict";

  const v4Number = "(?:25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9][0-9]|[0-9])"; // SHIELD
  const v4 = `(?:${v4Number}\\.){3}${v4Number}`; // SHIELD
  const v6Group = "(?:[0-9a-fA-F]{1,4})"; // SHIELD
  const v4Pattern = new RegExp(`^${v4}$`); // SHIELD
  const v6Pattern = new RegExp( // SHIELD
    "^(?:" + // SHIELD
      `(?:${v6Group}:){7}(?:${v6Group}|:)|` + // SHIELD
      `(?:${v6Group}:){6}(?:${v4}|:${v6Group}|:)|` + // SHIELD
      `(?:${v6Group}:){5}(?::${v4}|(?::${v6Group}){1,2}|:)|` + // SHIELD
      `(?:${v6Group}:){4}(?:(?::${v6Group}){0,1}:${v4}|(?::${v6Group}){1,3}|:)|` + // SHIELD
      `(?:${v6Group}:){3}(?:(?::${v6Group}){0,2}:${v4}|(?::${v6Group}){1,4}|:)|` + // SHIELD
      `(?:${v6Group}:){2}(?:(?::${v6Group}){0,3}:${v4}|(?::${v6Group}){1,5}|:)|` + // SHIELD
      `(?:${v6Group}:){1}(?:(?::${v6Group}){0,4}:${v4}|(?::${v6Group}){1,6}|:)|` + // SHIELD
      `(?::(?:(?::${v6Group}){0,5}:${v4}|(?::${v6Group}){1,7}|:))` + // SHIELD
    ")(?:%[0-9a-zA-Z-.:]{1,})?$", // SHIELD
  ); // SHIELD

  function isIPv4(input) { // SHIELD
    return v4Pattern.test(input); // SHIELD
  } // SHIELD
  function isIPv6(input) { // SHIELD
    return v6Pattern.test(input); // SHIELD
  } // SHIELD
  function isIP(input) { // SHIELD
    if (isIPv4(input)) return 4; // SHIELD
    if (isIPv6(input)) return 6; // SHIELD
    return 0; // SHIELD
  } // SHIELD

  const module = { isIP, isIPv4, isIPv6 }; // SHIELD
  const net = __cellobjects.__netModule = __cellobjects.__namespaceProxy( // SHIELD
    module, // SHIELD
    "node:net", // SHIELD
    [ // SHIELD
      "BlockList", "BoundSocket", "Server", "Socket", "SocketAddress", // SHIELD
      "Stream", "_TransferredBoundSocket", "_createServerHandle", // SHIELD
      "_normalizeArgs", "connect", "createConnection", "createServer", // SHIELD
      "getDefaultAutoSelectFamily", "getDefaultAutoSelectFamilyAttemptTimeout", // SHIELD
      "setDefaultAutoSelectFamily", "setDefaultAutoSelectFamilyAttemptTimeout", // SHIELD
    ], // SHIELD
  ); // SHIELD
  Object.defineProperty(module, "default", { // SHIELD
    value: net, // SHIELD
    configurable: true,
    writable: true,
  });
})();
