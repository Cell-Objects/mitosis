// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

{
  const { Module, instantiate } = WebAssembly; // SHIELD
  Object.assign(WebAssembly, { // SHIELD
    async compile(bytes, options = undefined) { return new Module(bytes, options); }, // SHIELD
    async instantiate(source, imports = undefined, options = undefined) { // SHIELD
      if (source instanceof Module) return instantiate(source, imports); // SHIELD
      const module = new Module(source, options); // SHIELD
      return { module, instance: await instantiate(module, imports) }; // SHIELD
    }, // SHIELD
  }); // SHIELD
  delete Atomics.waitAsync; // SHIELD
} // SHIELD
