# Static assets

Static assets serve the files of a directory, with a Worker or without one.
`cellobjects deploy` uploads the directory to the fleet bucket with the deployment,
and a node copies all of them to its own disk before it switches to the new
version. No request waits for the bucket. Read the
[Cloudflare Static Assets documentation](https://developers.cloudflare.com/workers/static-assets/)
for the standard behavior.

## Example

The [Static assets example](../../examples/static-assets) serves an HTML file
from the `public` directory without a Worker. A `_headers` file adds a response
header, and a `_redirects` file moves `/home` to `/`.

## API

The `assets` block configures the directory and the routing:

- `directory` names the directory to upload.
- `binding` exposes `env.ASSETS.fetch()` to a Worker.
- `html_handling` maps a path to an HTML file.
- `not_found_handling` selects `single-page-application` or `404-page`.
- `run_worker_first` sends a matching request to the Worker first.
- A `_headers` file and a `_redirects` file in the directory set headers and
  redirects.

## Deployment

The `assets` block accepts `directory`, `binding`, `html_handling`,
`not_found_handling`, and `run_worker_first`. Any other key stops the
deployment. A project with `assets` and no `main` cannot set `run_worker_first`
or declare a binding.

`cellobjects deploy` stores each file body once under its SHA-256 digest, and a
redeploy uploads only the changed bodies. A file with an unknown extension gets
no `Content-Type` header, as with Wrangler.

### What is published

Everything in the directory becomes public, except:

- a file or a directory whose name begins with a dot, at any depth. A copy of
  `.env`, `.dev.vars` or `.git` in the directory therefore stays private.
  `.well-known` is public, because it is there for strangers to read.
- what a `.assetsignore` file in the root of the directory names. It has the
  format of `.gitignore`, as with Wrangler, and capital letters count as small
  ones.
- `_headers`, `_redirects` and `.assetsignore` themselves.

The last line that fits a name decides, so a line of `.assetsignore` that begins
with `!` publishes a name after all. **A Worker that reads
`.vite/manifest.json` with `env.ASSETS.fetch()` needs this line:**

```gitignore
!/.vite
```

A wide line does more than it seems to: `!*.js` publishes `.eslintrc.js` too.

`cellobjects deploy` and `cellobjects dev` publish the same files, and both name
what stayed private:

```
not published: ".env", ".vite/": a name that begins with a dot stays private, ...
```

A secret in a file without a dot, such as `id_rsa` or `backup.sql`, is published
like any other file. Keep it out of the directory.

Deploy the project of somebody else only after you have read it. Its code and its
assets directory can take in any file that you can read: `import` reaches outside
the project, and so does an assets directory behind a symbolic link.

## Routing

cellobjects looks up an asset only for a `GET` or a `HEAD` request. Every other
method goes to the Worker, or gets `405` when the project has none. `run_worker_first` takes `true`, or a list of up to
100 route patterns in which a `!` prefix excludes a path. A match sends the
request to the Worker first. The exact `/` pattern matches only the root path.

The `_redirects` rules run before any file lookup, and the first match wins. A
rule with status 301, 302, 303, 307, or 308 answers with a `Location` header. A
rule with status 200 restarts routing at the local path and keeps the original
URL. A redirect keeps the query string of the request, unless its destination has
one.

`html_handling` is `auto-trailing-slash` by default, which maps `/about` to
`/about.html` and `/about/` to `/about/index.html`. The other modes are
`force-trailing-slash`, `drop-trailing-slash`, and `none`. A non-canonical
spelling gets a `307` to the canonical path with the query string.

Nodes switch to a new version one after the other. Until the last one has, a page
from a new node can name a file that an old node does not have yet. Keep the
files of the last version in the directory for one more deploy if that matters.

`not_found_handling` set to `single-page-application` returns `/index.html`
with status 200, and `404-page` returns the nearest `404.html` with status 404.
With a Worker, cellobjects applies it only to a navigation request, or to every
request when `run_worker_first` is a list, and the Worker answers any other miss.
With no Worker and no match, the node answers `404`.

## Responses

A node keeps the files of the versions in use and of the one before, in its data
directory. A version whose files cannot all be copied does not go live, and the
old one serves on.

The `ETag` is the strong SHA-256 digest of the body, so `If-None-Match` gives
`304`. A `Range` header gives `206`, an unsatisfiable range gives `416`, and a
`HEAD` response keeps the real `Content-Length`. A plain response carries
`Cache-Control: public, max-age=0, must-revalidate`. Use a `_headers` rule to
set a long `Cache-Control` on a content-hashed file.

A `binding` exposes `env.ASSETS.fetch()`, which takes a `Request`, a `URL`, or a
string. It answers `405` for a method other than `GET` or `HEAD`, and it always
applies `not_found_handling`. It follows a redirect, such as `/about.html` to
`/about`, unless the request has `redirect: "manual"`. A visitor's own request has
that mode, so `env.ASSETS.fetch(request)` hands the redirect to the visitor.

A project without a Worker can have `vars` and a dotenv file. They have no effect
and are not uploaded.

## Differences from Cloudflare

- cellobjects does not compress an asset response. Use a compressing ingress proxy
  when a client needs gzip or brotli.
- cellobjects has no edge cache. Each node keeps every file of the versions it
  serves on its own disk, and requires browser revalidation.
- Nodes switch to a new version one by one. Until a node has switched, it answers
  `404` for a file that only the new version has.
- cellobjects reads `If-None-Match` and `If-Range`. It sends no `Last-Modified` header
  and reads no `If-Modified-Since` header.
- A `_headers` file cannot change `connection`, `content-length`, or
  `transfer-encoding`.
- A deployment can contain 20,000 assets and 7 MiB in total. Cloudflare has no
  limit for the total. A file can be at most 25 MiB, so the total counts first. `CELLOBJECTS_MAX_ASSET_FILE_BYTES` changes the per-file limit, and it
  must have the same value on the deployment builder and the managed deployment
  agent. A process reads it once, so a new value needs
  a restart. An error for a file that is too large reports its path, its size,
  and the limit. Each `_headers` or `_redirects` file has a 100 KiB limit.
- `cellobjects deploy` accepts only `directory`, `binding`, `html_handling`,
  `not_found_handling`, and `run_worker_first` in the `assets` block.
- A name that begins with a dot stays private unless `.assetsignore` publishes
  it. Wrangler publishes it unless `.assetsignore` names it.
- In what it publishes, `cellobjects deploy` refuses a symbolic link, a special
  file, a non-UTF-8 name, an unsafe decoded path, and a `_worker.js` entry. A
  `.assetsignore` that names the entry keeps it private, and the deployment goes
  on.
- The assets binding has one method, `fetch()`. cellobjects supplies no `unstable_`
  helper.

The [Cloudflare compatibility](../cloudflare-compat.md#services) page
lists the runtime APIs and the unsupported services.
