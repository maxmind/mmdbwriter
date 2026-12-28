# CHANGELOG

## 2.0.0

- Changed the module path to `github.com/maxmind/mmdbwriter/v2`.
- The module no longer depends on `go4.org/netipx`.
- Changed `Tree.Insert`, `Tree.InsertFunc`, `Tree.InsertRange`,
  `Tree.InsertRangeFunc`, and `Tree.Get` to use `net/netip` types instead of
  `net.IP` and `net.IPNet`. This removes conversion overhead for callers that
  already use `netip.Prefix` values and for database loading through
  maxminddb-golang. Inserted prefixes are masked before insertion, invalid
  prefixes now return errors, IPv6 prefixes and ranges are rejected by IPv4
  trees, IPv4-mapped prefixes at `/96` or longer are treated as IPv4 prefixes,
  IPv4-mapped prefixes shorter than `/96` are rejected, and aliased or reserved
  network errors report masked `netip.Prefix` values.
- `Tree.InsertRange`, `Tree.InsertRangeFunc`, and `Tree.InsertRangePureFunc` now
  skip a reserved or aliased network inside the range. Before, the insert failed
  part of the way through if the network was one of the subnets of the range. A
  range that is exactly such a network, or that starts or ends inside one, still
  returns an error.
- The range insert methods now accept an IPv6 range that starts at `::ffff:0:0`
  or ends at `::ffff:ffff:ffff`, so that a range can cover all IPv4-mapped
  addresses. Before, a range with one IPv4-mapped IP and one IPv6 IP returned an
  error. A range that starts or ends at another IPv4-mapped address and has an
  IPv6 IP at the other end still returns an error. In an IPv6 range that covers
  the IPv4-mapped addresses, that part does not change IPv4 data, and its
  callbacks see an IPv6 subnet. A range with two IPv4-mapped ends is an IPv4
  range.
- On an IPv6 tree with `DisableIPv4Aliasing`, `Tree.Get` now looks up an
  IPv4-mapped address as IPv6, as a reader of the written database does. Before,
  `Get` looked it up as IPv4 and could return a value that the written database
  does not have at that address.
- `Load` with `DisableIPv4Aliasing` now keeps a record at an IPv4-mapped network
  where it is. Before, `Load` moved it to the IPv4 network, where it could
  replace IPv4 data.
- Split inserter callbacks into `inserter.PureFunc` and `inserter.Func`.
  - `PureFunc` receives the existing and new values. `Options.Inserter`, the
    default `Tree.Insert` and `Tree.InsertRange` paths, `Tree.InsertPureFunc`,
    `Tree.InsertRangePureFunc`, and every function in the `inserter` package use
    it. Its result and error must depend only on those values, so an insertion
    may memoize repeated argument pairs. `Tree.InsertRangePureFunc` shares the
    memo across the entire range, as does `Tree.InsertRange` when
    `Options.Inserter` is set. With the default nil inserter, `Tree.InsertRange`
    takes the direct-value path and there is no memo.
  - `Options.Inserter` callbacks are now memoized. Existing callbacks still
    compile, but those that count calls, allocate identifiers, or depend on
    mutable state must instead use `Tree.InsertFunc` or `Tree.InsertRangeFunc`,
    which run for every covered record.
  - `Func` also receives an `inserter.Metadata` describing the insertion and the
    existing tree record: `InsertedNetwork`, `ExistingDepth`, `ExistingAddr`,
    `TreeDepth`, and the derived `InsertedDepth()` and `ExistingNetwork()`. Only
    `Tree.InsertFunc` and `Tree.InsertRangeFunc` accept it, and they call it
    separately for every covered record. A caller can compare the inserted
    network with the current record without a separate lookup, and the common
    and load paths stay unable to depend on tree metadata.
  - Metadata reports the record as prior splits and merges left it, not the
    network that established its value. A policy that depends on that provenance
    must keep the state in its values. Range metadata reports each decomposed
    subnet.
  - `Metadata.ExistingNetwork()` follows the inserted network's address family.
    For an IPv4 insert into an IPv6 tree, a record above the IPv4 subtree
    remains in IPv6 form. Only `Options.DisableIPv4Aliasing` reaches such a
    record: aliasing splits the path down to depth 96, so an IPv4 insert into a
    default IPv6 tree resolves at depth 97 or deeper. Every covered record
    reports its own extent, including records more specific than the inserted
    network, so an insert covering several records tells the callback which one
    it is resolving.
  - `inserter.Replace`, `inserter.TopLevelMerge`, and `inserter.DeepMerge`
    replace `inserter.ReplaceWith`, `inserter.TopLevelMergeWith`, and
    `inserter.DeepMergeWith`.
  - `inserter.FuncGenerator` was removed. It was the network-aware inserter API,
    and `inserter.Func` replaces it: pass one to `Tree.InsertFunc` or
    `Tree.InsertRangeFunc` and read `Metadata.InsertedNetwork` in place of the
    network the generator closed over, or `Metadata.ExistingNetwork()` for the
    record being replaced.
  - A nil function passed to `Tree.InsertFunc`, `Tree.InsertRangeFunc`,
    `Tree.InsertPureFunc`, or `Tree.InsertRangePureFunc` returns an error.
    `Options.Inserter` may still be nil, which is equivalent to
    `inserter.Replace`.
  - Non-nil callback results become tree-owned and must not be modified after
    the function returns. As in v1, a callback that returns an error partway
    through the covered records leaves the records already visited holding their
    new values. Installed equal values, and records that become equally empty,
    may coalesce during error unwinding, while an error before any result leaves
    the tree logically unchanged. Interning now validates values per record, so
    more error kinds can fire mid-walk.
- Reduced allocations on the tree insert and serialization hot paths, lowering
  memory pressure and GC overhead during large builds.
- Inserting into or writing the same tree from an insertion callback or custom
  writer now returns an error, preventing tree corruption.
- Improved insertion performance, especially for networks inserted in address
  order and databases loaded with `Load`.
- Reworked value storage to intern every value node once in a content-addressed
  store: scalars, strings, and each nested map and slice. A seeded structural
  hash keys the store, and an exact comparison resolves each collision. Scalars
  and strings hold their final MMDB wire encoding in shared arenas, and
  containers hold canonical child references. The store otherwise releases
  inserted Go value graphs instead of retaining them, which substantially
  reduces peak memory for large builds with repeated or overlapping data.
- Values returned by `Tree.Get`, and existing values passed to inserter
  functions, are shared, read-only views. The store materializes each view once
  and keeps it until its node is released. Views are equal to the inserted
  values but are not necessarily the same Go objects. The new value an inserter
  receives is the value passed to the insert call, or a shared view of the
  decoded record during `Load`. Treat both arguments as read-only. Call `Copy`
  before you modify such a value, and never modify a value after you insert it.
- `Load` now interns records into the value store directly from the database
  decoder, without building intermediate Go map and slice graphs. A cache of one
  stored reference per source data offset makes repeated records cheap. `Load`
  releases the cache before it returns. Networks that share a data record share
  one stored value, so custom inserters must copy values before modifying them.
  A non-nil `Options.Inserter` also materializes a view of each decoded record
  for its callback. `Load` now returns an error for a source record whose map
  repeats a key. The previous decoder collapsed duplicate keys silently.
- `Load` and the `mmdbtype` decoders now use the cursor unmarshaling API from
  maxminddb-golang v2.6.0. Custom decoding returns validated successor cursors,
  while shared source containers remain cached by their resolved offsets.
- A `Tree` is not safe for concurrent use. In v1, concurrent lookups on a tree
  that was not being modified were safe. In v2, lookups materialize shared views
  lazily, so the caller must synchronize even concurrent `Tree.Get` calls.
- Added `Options.RefcountAudit`, which makes the tree audit its reference counts
  after every insert that reaches the value store, including failed inserts, and
  after every successful load. An audit failure comes back as a
  `*RefcountAuditError`, which means the tree's internal invariants are broken
  and retrying cannot help. Setting the `MMDBWRITER_REFCOUNT_AUDIT` environment
  variable turns the audit on for every tree in the process. The audit is a
  debugging tool. It slows each insert to a full walk of the tree and the store,
  and it disables recycling of released value, tree-node, and path slots so
  stale references remain invalid. Mutation-heavy trees retain those slots until
  they are discarded.
- Inserting a raw `mmdbtype.Pointer` value now returns an error. The previous
  writer emitted it as a literal, dangling pointer that no reader could resolve.
  Raw-pointer validation applies to direct inserts and to inserter results. A
  custom inserter can receive an unsupported input value and must replace or
  discard it.
- `mmdbtype.Uint128` now uses `High` and `Low` uint64 fields, with
  `Uint128FromBig` and `BigInt` conversions. Returned values and existing
  inserter arguments are now `Uint128`; update pointer type assertions
  accordingly. Thanks to Luiz Ferraz (@Fryuni). GitHub #39.
- `mmdbtype.Uint128` now marshals to JSON as an unquoted decimal integer.
- Reworked tree storage to use indexed arenas with stable node addresses. Merged
  nodes and materialized sparse paths are recycled during mutation. Finalization
  releases the expanded path arena and uses 32-bit node numbers. Audit mode
  retains retired slots to detect stale references.
- Removed `Options.KeyGenerator` and the `KeyGenerator` interface. There is no
  replacement. Record values are now indexed by a seeded structural content
  hash, and values are compared exactly before deduplication, so hash collisions
  cannot substitute a different value. A generator supplied for performance can
  simply be deleted, as the built-in hashing subsumes it. A generator that
  deliberately returned the same key for values you wanted collapsed has no
  equivalent: those values are now kept separate, which changes output rather
  than failing to compile.
- Changed `inserter.DeepMerge` to reuse existing maps and slices when a merge
  does not change their contents and retain unchanged nested containers,
  avoiding unnecessary cloning and reindexing. Its result must therefore be
  treated as immutable.
- `Load` now returns an error when a database's metadata declares an unsupported
  `ip_version` or `record_size` rather than using the value unchecked.
- `New` now returns an error for an unsupported `Options.RecordSize`. Such a
  value previously reached serialization, where a negative one panicked and any
  other unsupported one failed only after output had been written.
- `New` now returns an error for a negative `Options.BuildEpoch`. It was
  previously written to the metadata as a very large `build_epoch`, producing a
  database that readers accept but that carries a nonsense build time.
- `mmdbtype.Float32.Equal` and `mmdbtype.Float64.Equal` now compare the wire
  encoding rather than the Go value. `+0.0` and `-0.0` are no longer equal, and
  two NaNs with the same bit pattern now are. This makes equality agree with
  deduplication, which is already exact. In v1 an inserted signed zero was kept
  or discarded depending on whether an unrelated sibling key changed in the same
  insertion; it is now always kept.
- Identical search subtrees now share serialized nodes, reducing database size
  without changing insertion or lookup behavior. Tools that traverse the written
  search tree must support shared nodes and backward references, including in
  IPv4-only trees and trees with IPv4 aliasing disabled.
- `WriteTo` now writes the most reused record values first, so they get shorter
  pointers. A rewritten GeoIP Enterprise database is about 8% smaller. Lookup
  results do not change. More search-tree records now point to values nested in
  other records, which maxminddb-golang `Reader.Verify()` before v2.7.0 rejects.
- The default record size is now the smallest of 24, 28, and 32 that fits the
  database, so it can change as the database grows. `Load` no longer keeps the
  source database's record size. Set `Options.RecordSize` to use a fixed size.
- `WriteTo` now returns an error before it writes anything if the database does
  not fit in the explicit `Options.RecordSize`. Before, it wrote part of the
  search tree and then returned the error.
- Fixed reserved and aliased network errors to use the insertion's address
  family. IPv6 prefixes within `::/96` now remain IPv6 in the error fields and
  messages instead of being reported as IPv4.

## 1.2.0 (2026-01-14)

- The `mmdbtype.Unmarshaler` now caches nested structures, maps and slices, in
  addition to top-level values. This improves performance when loading databases
  with shared nested data structures.
- The zero value of `mmdbtype.Unmarshaler` is now documented as safe to use for
  unmarshaling without caching enabled. Use `NewUnmarshaler()` when you want
  caching.

## 1.1.0 (2025-10-08)

- Removed unnecessary deep copies in inserter. GitHub #119.
- Converted to IPv4 in reserved network errors when inserting IPv4 into an IPv6
  tree. GitHub #77.
- Added typed errors for errors inserting into aliased and reserved networks.
  GitHub #71.
- Added support for custom key generators. GitHub #70.
- Improved performance of the default key generator. GitHub #70.

## 1.0.0 (2023-09-27)

- First tagged release.
