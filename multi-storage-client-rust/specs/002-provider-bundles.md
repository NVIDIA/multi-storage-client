# 002: Native Rust provider bundles

## Contract

Applications implement `ProviderBundle` to expose one or more named
`BundleBackend` configurations and an optional shared metadata provider.
Each backend can supply an independent credential provider.

```rust
pub trait ProviderBundle: Send + Sync {
    fn storage_backends(&self) -> &BTreeMap<String, BundleBackend>;
    fn metadata_provider(&self) -> Option<Arc<dyn MetadataProvider>>;
}
```

The methods synchronously expose already-loaded state. Dataset and storage
location discovery run in the async factory or in application code before
passing a direct instance to the builder. Storage credentials can still be
fetched lazily when a backend signs its first request.

- For a YAML profile, register a `ProviderBundleFactory` under the
  `provider_bundle.type` tag and pass the `ProviderBundleRegistry` to
  `StorageClientBuilder::with_provider_bundle_registry`. The factory receives
  the `provider_bundle.options` mapping, defaulting to an empty mapping,
  and returns `BoxFuture<'static, Result<Arc<dyn ProviderBundle>>>`.
  Configuration loading and URL resolution can precede registration.
- For a preloaded instance, pass `Arc<dyn ProviderBundle>` to
  `StorageClientBuilder::from_provider_bundle`. The builder uses its default
  retry policy unless the application supplies an override.

Both entry points validate and construct the same backend configurations at
build time. An empty bundle, an empty or control-character backend name, and
a multi-backend bundle without metadata all return `InvalidConfig` before
any backend is constructed. Bundles own storage, credentials, and metadata
selection. Combining a bundle with another configured provider or an
explicit metadata override is invalid.

## Routing and backend lifecycle

- A single backend accepts an omitted route or its own name and uses the
  existing metadata mutation contract. A bundle without metadata exposes
  its single backend directly.
- With multiple backends, a committed `Exists` mapping must include a
  recognized backend name. A missing or unknown route is an integrity error.
  Deleted and untracked keys return `NotFound` before backend access.
- Reads, ranges, and downloads use the selected backend and its
  provider-relative key. Logical metadata and listing use the shared metadata
  provider. In a multi-backend bundle, file probes follow logical symlinks
  and require a committed file entry with a valid route, without accessing
  storage. Transfer errors retain existing error categories.
- Multiple backends expose a read-only namespace. Mutations fail before
  metadata or storage I/O. Shutdown visits every constructed backend even
  when one fails. If construction fails partway, completed backends are
  shut down and the original construction error is returned.
- S3 and s8k accept an injected credential source and require signing for that
  backend. MSC uses the lazy, synchronized expiry cache unless the source
  manages refresh per request. File credentials observe atomic replacement
  on the next request. Other adapters use their existing construction paths
  and may manage credentials inside an application-owned storage factory.

## Compatibility and cost

Existing Rust physical and metadata profiles keep their routing and retry
behavior. The bundle field reuses the Python `type` and `options` shape.
Code constructing `ProfileConfig` with a struct literal sets
`provider_bundle: None` for a physical profile.
Python MSC, the PyO3 accelerator, and their types require no changes. Native
backend availability follows the crate's current feature flags. Static
composite profiles and replica configuration remain deferred.

Construction creates one shared provider per backend. A routed transfer adds
one metadata resolution and one backend-name lookup while retaining the
selected backend's retry, memory, and streaming behavior.

## Implementation and verification

| Area | Change and verification |
| --- | --- |
| `config/` | Parse the bundle field, validate incompatible settings, and redact opaque options. Test valid, malformed, conflicting, and secret-bearing configuration. |
| `provider/` and `client/` | Document the bundle trait and both builder entry points in Rustdoc. Validate and build YAML and direct bundles through the same path. Test single and multiple routes, invalid bundles and mappings, read-only behavior, range reads, downloads, and shutdown. |
| `tests/` | Exercise two independent S3 credential sources through the native signing path. Verify lazy initialization, cache reuse, and rotation. |

Run the native formatting, Clippy, unit, and integration checks with default
and disabled S3 support as applicable. Verify the application boundary with an
out-of-tree SDK adapter against a service fixture and signed storage requests.
