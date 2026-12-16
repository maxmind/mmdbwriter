// Package mmdbwriter provides the tools to create and write MaxMind DB
// files.
package mmdbwriter

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"math/bits"
	"net/netip"
	"os"
	"slices"
	"time"

	"github.com/oschwald/maxminddb-golang/v2"

	"github.com/maxmind/mmdbwriter/v2/inserter"
	"github.com/maxmind/mmdbwriter/v2/mmdbtype"
)

var (
	metadataStartMarker  = []byte("\xAB\xCD\xEFMaxMind.com")
	dataSectionSeparator = []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}
)

// Options holds configuration parameters for the writer.
type Options struct {
	// BuildEpoch is the database build timestamp as a Unix epoch value. It
	// defaults to the epoch of when New was called.
	BuildEpoch int64

	// DatabaseType is a string that indicates the structure of each data record
	// associated with an IP address. The actual definition of these structures
	// is left up to the database creator.
	DatabaseType string

	// Description is a map where the key is a language code and the value is
	// the description of the database in that language.
	Description map[string]string

	// DisableIPv4Aliasing will disable the IPv4 aliasing in IPv6 trees. This
	// aliasing maps some IPv6 networks to the IPv4 network, e.g.,
	// ::ffff:0:0/96.
	//
	// Insert still stores an IPv4-mapped prefix at /96 or longer as IPv4. A
	// reader of the written database does not find it at the IPv4-mapped
	// address, and neither does Get.
	DisableIPv4Aliasing bool

	// IncludeReservedNetworks will allow reserved networks to be added to the
	// database.
	//
	// If this is false, any attempt to insert into these networks will result
	// in an error and inserting a network that contains a reserved network will
	// result in the reserved portion of the network being excluded. Reserved
	// networks that are globally routable to an individual device, such as
	// Teredo, may still be added.
	IncludeReservedNetworks bool

	// IPVersion indicates whether an IPv4 or IPv6 database should be built. An
	// IPv6 database supports both IPv4 and IPv6 lookups. The default value is
	// "6" for IPv6.
	IPVersion int

	// Languages is a slice of strings, each of which is a locale code. A given
	// record may contain data items that have been localized to some or all of
	// these locales. Records should not contain localized data for locales not
	// included in this slice.
	Languages []string

	// RecordSize indicates the number of bits in a record in the search tree.
	// The supported values are 24, 28, and 32. A smaller size will result in a
	// smaller database, but it will limit the maximum size of the database.
	// The default, 0, makes each WriteTo call use the smallest size that fits
	// the database. With an explicit size, WriteTo returns an error if the
	// database does not fit.
	RecordSize int

	// DisableMetadataPointers prevents the use of pointers in the metadata
	// section of the database. This option exists to avoid bugs in reader
	// implementations that do not correctly handle metadata pointers. Its
	// use should primarily be limited to existing database types.
	DisableMetadataPointers bool

	// RefcountAudit makes this tree audit its value-store reference counts
	// after every insert that reaches the value store, including failed
	// inserts, and after every successful load. The audit is a debugging tool.
	// It slows each insert to a full walk of the tree and the store and disables
	// recycling of released value, tree-node, and path slots. Mutation-heavy trees
	// retain those slots until the tree is discarded. Setting the
	// MMDBWRITER_REFCOUNT_AUDIT environment variable turns the audit on for every
	// tree in the process.
	RefcountAudit bool

	// Inserter is the default pure function for Insert, InsertRange, and Load.
	// Nil uses the direct-value path: it replaces the old value without callback
	// or memoization overhead. Explicit inserter.Replace gives the same result
	// but skips this optimization. Methods that take an inserter function
	// ignore this option.
	//
	// inserter.PureFunc documents the rules an Inserter must follow: purity,
	// which values it may modify, and which unvalidated inputs it can receive.
	// The existing value it sees is equal to, but not necessarily the same
	// object as, the value originally inserted.
	//
	// Purity is required, not advisory. An Inserter runs once per distinct
	// existing value, not once per covered record, so one that counts calls or
	// reads mutable state gives results that depend on the tree's shape. Pass
	// such a function to InsertFunc or InsertRangeFunc, which never memoize.
	//
	// The partial-failure behavior is the same as InsertFunc's.
	Inserter inserter.PureFunc
}

// Tree represents a MaxMind DB search tree.
//
// A Tree is not safe for concurrent use. Callers sharing a Tree between
// goroutines must serialize calls to its methods, including Get. Lookups can
// update internal caches even when no inserts are running.
//
// Insertion callbacks and writers passed to WriteTo must not insert into,
// remove from, or call WriteTo on the same tree. Those calls return an error
// before making changes. Defer such operations until the outer call returns.
// Synchronous Get calls and operations on other trees are allowed.
type Tree struct {
	buildEpoch              int64
	databaseType            string
	valueStore              *valueStore
	description             map[string]string
	disableMetadataPointers bool
	// disableIPv4Aliasing means the written tree has no alias for the
	// IPv4-mapped addresses, so lookups must not unmap them.
	disableIPv4Aliasing bool
	ipVersion           int
	languages           []string
	// recordSize is the configured record size. Zero makes each WriteTo call
	// choose the smallest size that fits.
	recordSize int
	// Node blocks preserve pointer stability while retired slots are reused.
	nodeBlocks         [][]node
	nodeCountAllocated int
	// nodeNumbers and nodeCount are invalidated by mutation and rebuilt lazily
	// by finalize before writing.
	nodeNumbers []uint32
	// dataOrder lists the record values in the order that WriteTo writes
	// them. finalize builds it, and mutation clears it with nodeNumbers.
	dataOrder []valueRef
	// freeNodes and freePaths hold retired slot indexes ready for reuse.
	freeNodes []nodeIndex
	freePaths []nodeIndex
	// poisonTreeSlots prevents index reuse so stale references keep failing.
	// New enables it with refcountAudit to expose use-after-free bugs.
	poisonTreeSlots bool
	// paths stores sparse insertion paths until they are materialized.
	paths     []compressedPath
	root      nodeIndex
	treeDepth int

	// mutating protects traversal and temporary references from reentrant
	// mutation by insertion callbacks and writers. Each entry point must check
	// and set it before preparing values, retaining references, or finalizing
	// the tree. It does not synchronize concurrent access.
	mutating bool

	insertCursor insertCursor
	// Tests retain the recursive root walk as an oracle for cursor insertion.
	disableInsertCursor bool

	nodeCount int
	inserter  inserter.PureFunc
	// refcountAudit runs the full ownership audit after every insert that
	// reaches the value store and after every successful load. New sets it from
	// Options.RefcountAudit or the MMDBWRITER_REFCOUNT_AUDIT environment variable.
	refcountAudit bool
}

// New creates a new Tree.
func New(opts Options) (*Tree, error) {
	tree := &Tree{
		buildEpoch:              time.Now().Unix(),
		databaseType:            opts.DatabaseType,
		description:             map[string]string{},
		disableMetadataPointers: opts.DisableMetadataPointers,
		disableIPv4Aliasing:     opts.DisableIPv4Aliasing,
		ipVersion:               6,
		nodeBlocks:              [][]node{make([]node, nodeBlockSize)},
		nodeCountAllocated:      1,
		root:                    rootNodeIndex,
		refcountAudit: opts.RefcountAudit ||
			os.Getenv("MMDBWRITER_REFCOUNT_AUDIT") != "",
	}

	if opts.BuildEpoch != 0 {
		tree.buildEpoch = opts.BuildEpoch
	}

	if opts.Description != nil {
		tree.description = opts.Description
	}

	if opts.IPVersion != 0 {
		tree.ipVersion = opts.IPVersion
	}

	tree.poisonTreeSlots = tree.refcountAudit
	tree.valueStore = newValueStore()
	tree.valueStore.poisonFreedRefs = tree.refcountAudit

	if opts.Languages != nil {
		tree.languages = opts.Languages
	}

	tree.recordSize = opts.RecordSize

	if opts.Inserter != nil {
		tree.inserter = opts.Inserter
	}

	switch tree.ipVersion {
	case 6:
		tree.treeDepth = 128
	case 4:
		tree.treeDepth = 32
	default:
		return nil, fmt.Errorf("unsupported IPVersion: %d", tree.ipVersion)
	}

	if tree.recordSize != 0 {
		if err := validateRecordSize(tree.recordSize); err != nil {
			return nil, err
		}
	}

	if tree.buildEpoch < 0 {
		return nil, fmt.Errorf("BuildEpoch must not be negative: %d", tree.buildEpoch)
	}

	if tree.ipVersion == 6 && !opts.DisableIPv4Aliasing {
		if err := tree.insertIPv4Aliases(); err != nil {
			return nil, err
		}
	}

	if !opts.IncludeReservedNetworks {
		err := tree.insertReservedNetworks()
		if err != nil {
			return nil, err
		}
	}

	return tree, nil
}

// recordSizes lists the supported record sizes, smallest first.
var recordSizes = []int{24, 28, 32}

func validateRecordSize(recordSize int) error {
	if !slices.Contains(recordSizes, recordSize) {
		return fmt.Errorf("unsupported RecordSize: %d", recordSize)
	}
	return nil
}

// metadataDimension narrows a search tree dimension read from metadata. The
// caller, or New, checks which values are supported. This rejects zero, which
// cannot be told apart from an unset or automatic option, and values above
// math.MaxInt32, which the uint to int conversion would not check.
func metadataDimension(name string, value uint) (int, error) {
	if value == 0 || value > math.MaxInt32 {
		return 0, fmt.Errorf("unsupported %s in metadata: %d", name, value)
	}
	return int(value), nil
}

// Load loads an existing database into the writer. It interns records into
// the value store directly from the database, without building intermediate
// map and slice graphs. Source networks that share a data offset share one
// stored value. Load does not keep the source record size: with the default
// Options.RecordSize, WriteTo chooses the smallest size that fits, so a 28-bit
// source can be written with 24-bit records.
// During the load, a cache holds one reference per distinct offset in the
// source data section. Load releases the cache before it returns. A non-nil
// Options.Inserter also receives a materialized view of each decoded
// record. The inserter must treat its value arguments as immutable and must copy
// a value before modifying it.
func Load(path string, opts Options) (*Tree, error) {
	db, err := maxminddb.Open(path)
	if err != nil {
		return nil, fmt.Errorf("opening %s: %w", path, err)
	}
	defer db.Close()

	metadata := db.Metadata
	if opts.DatabaseType == "" {
		opts.DatabaseType = metadata.DatabaseType
	}

	if opts.Description == nil {
		opts.Description = metadata.Description
	}

	if opts.IPVersion == 0 {
		opts.IPVersion, err = metadataDimension("ip_version", metadata.IPVersion)
		if err != nil {
			return nil, fmt.Errorf("loading %s: %w", path, err)
		}
	}

	if opts.Languages == nil {
		opts.Languages = metadata.Languages
	}

	// The written tree does not keep the source record size, but the reader
	// uses it to read the source tree.
	sourceRecordSize, err := metadataDimension("record_size", metadata.RecordSize)
	if err != nil {
		return nil, fmt.Errorf("loading %s: %w", path, err)
	}
	if !slices.Contains(recordSizes, sourceRecordSize) {
		return nil, fmt.Errorf(
			"loading %s: unsupported record_size in metadata: %d",
			path,
			sourceRecordSize,
		)
	}

	tree, err := New(opts)
	if err != nil {
		return nil, fmt.Errorf("creating tree for %s: %w", path, err)
	}

	// The decoder interns records straight into the value store. It caches
	// one reference per source data offset, so shared records decode once.
	decoder := newStoreDecoder(tree.valueStore)
	defer decoder.close()

	var networkOpts []maxminddb.NetworksOption
	if opts.IPVersion == 6 && opts.DisableIPv4Aliasing {
		networkOpts = append(networkOpts, maxminddb.IncludeAliasedNetworks())
	}

	for res := range db.Networks(networkOpts...) {
		prefix := res.Prefix()
		if err := res.Err(); err != nil {
			return nil, fmt.Errorf("loading network %s from %s: %w", prefix, path, err)
		}

		value, err := decoder.decodeTopLevel(res)
		if err != nil {
			return nil, fmt.Errorf(
				"unmarshaling record for network %s from %s: %w", prefix, path, err,
			)
		}

		prefix, err = tree.normalizeLoadPrefix(prefix)
		if err != nil {
			tree.valueStore.release(value)
			return nil, err
		}

		err = tree.insertNormalizedRef(prefix, tree.inserter, value)
		tree.valueStore.release(value)
		if err != nil {
			return nil, fmt.Errorf("loading network %s from %s: %w", prefix, path, err)
		}
	}
	// The audit only balances once the decoder's offset cache has released
	// its references. close is idempotent, so the deferred call is a no-op.
	decoder.close()
	if err := tree.maybeAuditValueStore(); err != nil {
		return nil, err
	}
	return tree, nil
}

func (t *Tree) normalizeLoadPrefix(prefix netip.Prefix) (netip.Prefix, error) {
	// Database readers should already return valid, masked prefixes. Only
	// normalize mapped IPv4 prefixes so loaded data follows Insert semantics.
	if !prefix.IsValid() {
		return netip.Prefix{}, errors.New("loaded prefix is invalid")
	}
	if !prefix.Addr().Is4In6() {
		return prefix, nil
	}
	// Without the alias, a loaded IPv4-mapped prefix is a real IPv6 record.
	// As IPv4, it would replace the IPv4 data.
	if t.treeDepth == 128 && t.disableIPv4Aliasing {
		return prefix, nil
	}

	normalized, err := t.normalizeInsertPrefix(prefix)
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("normalizing loaded network %s: %w", prefix, err)
	}
	return normalized, nil
}

// Insert inserts a data value into the tree using the Tree's inserter function
// (defaults to inserter.Replace).
//
// The API requires inserted values to remain immutable.
func (t *Tree) Insert(prefix netip.Prefix, value mmdbtype.DataType) error {
	return t.insert(
		prefix,
		recordTypeData,
		insertResolver{pure: t.inserter},
		noNodeIndex,
		value,
	)
}

// InsertFunc will insert the output of the function passed to it. The arguments
// passed to the function are the existing value in the record, the new value
// passed to InsertFunc, and metadata for the insertion and existing record. The
// inserter function should return the mmdbtype.DataType to be inserted. In all
// cases, a nil value means an empty record.
//
// inserter.Func documents the rules the function must follow, including which
// values it may modify. The tree does not copy a value before the call, as not
// every function needs a copy and copying costs real time.
//
// The function must not insert into, remove from, or call WriteTo on this tree.
// Those calls return an error before making changes. The error's identity and
// message are not API guarantees. Operations on other trees are allowed.
//
// The callback may call Get on this tree. Such a lookup sees the insertion in
// progress. For example, it may return a /32 that becomes part of a /31 when
// the insertion finishes merging adjacent records with equal values.
//
// The function is called separately for every covered record, except that a
// reserved or aliased network inside the inserted network is skipped silently.
// A nil insertFunc returns an error. If the function returns an error partway through the
// covered records, the call returns the error but the records already visited
// keep their new values. A failure before any result is installed leaves
// values, record boundaries, and lookups logically unchanged. After a partial
// success, installed equal values, and records that become equally empty, may
// coalesce, so a retry can observe merged records.
//
// Nodes retired while restoring record boundaries are reused by later
// inserts. Audit mode retains retired slots to detect stale references.
func (t *Tree) InsertFunc(
	prefix netip.Prefix,
	value mmdbtype.DataType,
	insertFunc inserter.Func,
) error {
	if insertFunc == nil {
		return errNilInserterFunc
	}
	return t.insert(
		prefix,
		recordTypeData,
		insertResolver{withMetadata: insertFunc},
		noNodeIndex,
		value,
	)
}

// InsertPureFunc inserts the output of a function that receives the existing
// and new values but no insertion metadata. The function's result and error
// must depend only on its arguments. It must not depend on invocation count,
// order, or external mutable state. Repeated argument pairs may be memoized
// during the insert, and a non-nil result may be shared by multiple records. A
// nil pureFunc returns an error. The value ownership, callback restrictions,
// and partial-error rules are the same as for InsertFunc.
func (t *Tree) InsertPureFunc(
	prefix netip.Prefix,
	value mmdbtype.DataType,
	pureFunc inserter.PureFunc,
) error {
	if pureFunc == nil {
		return errNilInserterFunc
	}
	return t.insert(
		prefix,
		recordTypeData,
		insertResolver{pure: pureFunc},
		noNodeIndex,
		value,
	)
}

// insertResolver carries the callback for one insert. At most one field is
// non-nil: both nil for a direct value, an alias, or a reserved insert, and
// otherwise whichever kind the caller chose. resolve reads pure first, so a
// value with both set would silently ignore withMetadata.
type insertResolver struct {
	withMetadata inserter.Func
	pure         inserter.PureFunc
}

func (r insertResolver) hasFunc() bool {
	return r.withMetadata != nil || r.pure != nil
}

func (t *Tree) insert(
	prefix netip.Prefix,
	recordType recordType,
	resolver insertResolver,
	node nodeIndex,
	value mmdbtype.DataType,
) error {
	if t.mutating {
		return errReentrantMutation
	}
	t.mutating = true
	defer func() { t.mutating = false }()

	var err error
	if recordType == recordTypeData {
		prefix, err = t.normalizeInsertPrefix(prefix)
		if err != nil {
			return err
		}
	} else {
		if !prefix.IsValid() {
			return errors.New("prefix is invalid")
		}
		prefix = prefix.Masked()
		if err := t.checkInsertPrefixFamily(prefix); err != nil {
			return err
		}
	}
	iRec, err := t.newInsertRecord(recordType, resolver, node, value)
	if err != nil {
		return t.finishInsertAudit(err)
	}
	// finishInsert releases the record's references before the audit runs.
	// The defer is the panic-safety net: a caller-supplied inserter can
	// panic mid-traversal, and releaseResolved is a no-op once it has run.
	defer iRec.releaseResolved()
	err = t.insertPrepared(prefix, iRec)
	return t.finishInsert(iRec, err)
}

// insertNormalizedRef inserts an already interned value. It borrows the
// caller's reference, taking one of its own for the insert.
// Load currently keeps the tree private until it returns. The insertion guard
// also protects future callers that may already hold a reference to the tree.
func (t *Tree) insertNormalizedRef(
	prefix netip.Prefix,
	pureFunc inserter.PureFunc,
	value valueRef,
) error {
	if t.mutating {
		return errReentrantMutation
	}
	t.mutating = true
	defer func() { t.mutating = false }()

	if t.treeDepth == 32 && !prefix.Addr().Is4() {
		return errors.New("IPv6 prefixes cannot be inserted into an IPv4 tree")
	}
	t.valueStore.retain(value)
	iRec := t.newInsertRecordRef(
		recordTypeData,
		insertResolver{pure: pureFunc},
		noNodeIndex,
		value,
	)
	if pureFunc != nil {
		iRec.valueView = t.valueStore.materialize(value)
	}
	defer iRec.releaseResolved()
	return t.insertPrepared(prefix, iRec)
}

func (t *Tree) insertPrepared(
	prefix netip.Prefix,
	iRec *insertRecord,
) error {
	// Any insert can change the reachable node graph, so cached finalization
	// state must be rebuilt before the next write.
	t.invalidateFinalization()

	ip, prefixLen := t.prefixInsertIP(prefix)
	iRec.ip = ip
	iRec.prefixLen = prefixLen
	iRec.splitDepth = 0
	iRec.insertedAs4 = prefix.Addr().Is4()
	return t.insertWithCursor(iRec)
}

func (t *Tree) newInsertRecord(
	recordType recordType,
	resolver insertResolver,
	node nodeIndex,
	value mmdbtype.DataType,
) (*insertRecord, error) {
	// An inserter receives the caller's value as passed. Only inserter
	// results are interned. Interning the input here would cost a full intern
	// and a materialized view per insert. Overlay passes decode a fresh value
	// per source network, so that cost would buy nothing there.
	if resolver.hasFunc() {
		iRec := t.newInsertRecordRef(recordType, resolver, node, nilValueRef)
		iRec.valueView = value
		return iRec, nil
	}
	var ref valueRef
	if recordType == recordTypeData && value != nil {
		var err error
		ref, err = t.valueStore.intern(value)
		if err != nil {
			return nil, err
		}
	}
	return t.newInsertRecordRef(recordType, resolver, node, ref), nil
}

// newInsertRecordRef builds an insertRecord that owns the given reference,
// which releaseResolved releases.
func (t *Tree) newInsertRecordRef(
	recordType recordType,
	resolver insertResolver,
	node nodeIndex,
	ref valueRef,
) *insertRecord {
	return &insertRecord{
		recordType:   recordType,
		resolver:     resolver,
		insertedNode: node,
		tree:         t,
		value:        ref,

		store: t.valueStore,
	}
}

// finishInsert releases the memo and value references before the audit.
// It also audits failed inserts, where ownership mistakes can hide.
func (t *Tree) finishInsert(iRec *insertRecord, err error) error {
	iRec.releaseResolved()
	return t.finishInsertAudit(err)
}

// finishInsertAudit runs after temporary store references have been released.
// It preserves an insertion error while adding a typed audit failure when the
// insertion's store work left the tree unbalanced.
func (t *Tree) finishInsertAudit(err error) error {
	if auditErr := t.maybeAuditValueStore(); auditErr != nil {
		return errors.Join(err, auditErr)
	}
	return err
}

func (t *Tree) normalizeInsertPrefix(prefix netip.Prefix) (netip.Prefix, error) {
	if !prefix.IsValid() {
		return netip.Prefix{}, errors.New("prefix is invalid")
	}

	addr := prefix.Addr()
	if addr.Is4() {
		return prefix.Masked(), nil
	}
	if addr.Is4In6() {
		if prefix.Bits() < 96 {
			return netip.Prefix{}, errors.New(
				"IPv4-mapped prefixes shorter than /96 cannot be inserted",
			)
		}
		return netip.PrefixFrom(addr.Unmap(), prefix.Bits()-96).Masked(), nil
	}
	if err := t.checkInsertPrefixFamily(prefix); err != nil {
		return netip.Prefix{}, err
	}
	return prefix.Masked(), nil
}

func (t *Tree) checkInsertPrefixFamily(prefix netip.Prefix) error {
	if t.treeDepth == 32 && !prefix.Addr().Is4() {
		return errors.New("IPv6 prefixes cannot be inserted into an IPv4 tree")
	}
	return nil
}

func (t *Tree) prefixInsertIP(prefix netip.Prefix) ([16]byte, int) {
	prefixLen := prefix.Bits()
	return t.addrInsertIP(prefix.Addr(), prefixLen)
}

func (t *Tree) addrInsertIP(addr netip.Addr, prefixLen int) ([16]byte, int) {
	var ip [16]byte

	if addr.Is4() {
		ip4 := addr.As4()
		if t.treeDepth == 128 {
			copy(ip[12:], ip4[:])
			return ip, prefixLen + 96
		}

		copy(ip[:4], ip4[:])
		return ip, prefixLen
	}

	ip16 := addr.As16()
	copy(ip[:], ip16[:])
	return ip, prefixLen
}

func (t *Tree) lookupIP(addr netip.Addr) ([16]byte, bool) {
	if !addr.IsValid() {
		return [16]byte{}, false
	}

	if t.treeDepth == 32 {
		addr = addr.Unmap()
		if !addr.Is4() {
			return [16]byte{}, false
		}
		ip, _ := t.addrInsertIP(addr, addr.BitLen())
		return ip, true
	}

	if !t.disableIPv4Aliasing {
		addr = addr.Unmap()
	}
	ip, _ := t.addrInsertIP(addr, addr.BitLen())
	return ip, true
}

func (t *Tree) getPrefixForAddr(addr netip.Addr, prefixLen int) netip.Prefix {
	if !addr.IsValid() {
		return netip.Prefix{}
	}

	if t.treeDepth == 32 {
		addr = addr.Unmap()
		if !addr.Is4() {
			return netip.Prefix{}
		}
		prefix, err := addr.Prefix(prefixLen)
		if err != nil {
			return netip.Prefix{}
		}
		return prefix
	}

	unmapped := addr
	if !t.disableIPv4Aliasing {
		unmapped = addr.Unmap()
	}
	if unmapped.Is4() {
		if prefixLen >= 96 {
			prefixLen -= 96
			addr = unmapped
		} else {
			ip, _ := t.addrInsertIP(unmapped, unmapped.BitLen())
			addr = netip.AddrFrom16(ip)
		}
	}

	prefix, err := addr.Prefix(prefixLen)
	if err != nil {
		return netip.Prefix{}
	}
	return prefix
}

// InsertRange is the same as Insert, except it will insert all subnets within
// the range of IPs specified by `[start,end]`.
//
// If both IPs are IPv4 or IPv4-mapped, the range is an IPv4 range. An IPv6
// range may cover all IPv4-mapped addresses, but it cannot start or end inside
// them. The IPv4-mapped part of such a range does not change IPv4 data. It is
// an alias, which is skipped, or an IPv6 network if IPv4 aliasing is disabled.
//
// A reserved or aliased network inside the range is skipped silently, unless
// it is the whole range. A range that starts or ends inside such a network
// returns an error, and the subnets already inserted keep their new values.
func (t *Tree) InsertRange(
	start netip.Addr,
	end netip.Addr,
	value mmdbtype.DataType,
) error {
	return t.insertRange(
		start,
		end,
		recordTypeData,
		insertResolver{pure: t.inserter},
		noNodeIndex,
		value,
	)
}

// InsertRangeFunc is the same as InsertFunc, except it will insert all subnets
// within the range of IPs specified by `[start,end]`. The metadata's
// InsertedNetwork is the individual subnet being inserted, not the whole
// range. Subnets are inserted sequentially, so metadata for a later subnet
// reflects changes made by earlier subnets in the same call. A nil insertFunc
// returns an error. The callback restrictions documented on InsertFunc apply
// throughout the range. Reserved and aliased networks are handled as in
// InsertRange.
func (t *Tree) InsertRangeFunc(
	start netip.Addr,
	end netip.Addr,
	value mmdbtype.DataType,
	insertFunc inserter.Func,
) error {
	if insertFunc == nil {
		return errNilInserterFunc
	}
	return t.insertRange(
		start,
		end,
		recordTypeData,
		insertResolver{withMetadata: insertFunc},
		noNodeIndex,
		value,
	)
}

// InsertRangePureFunc is like InsertPureFunc, except it inserts all subnets
// within the range of IPs specified by `[start,end]`. Repeated argument pairs
// may be memoized across the entire range, not just within one of its subnets.
// A nil pureFunc returns an error. The callback restrictions documented on
// InsertFunc apply throughout the range. Reserved and aliased networks are
// handled as in InsertRange.
func (t *Tree) InsertRangePureFunc(
	start netip.Addr,
	end netip.Addr,
	value mmdbtype.DataType,
	pureFunc inserter.PureFunc,
) error {
	if pureFunc == nil {
		return errNilInserterFunc
	}
	return t.insertRange(
		start,
		end,
		recordTypeData,
		insertResolver{pure: pureFunc},
		noNodeIndex,
		value,
	)
}

var (
	ipv4MappedFirst = netip.MustParseAddr("::ffff:0.0.0.0")
	ipv4MappedLast  = netip.MustParseAddr("::ffff:255.255.255.255")
)

func (t *Tree) insertRange(
	start netip.Addr,
	end netip.Addr,
	recordType recordType,
	resolver insertResolver,
	node nodeIndex,
	value mmdbtype.DataType,
) error {
	if t.mutating {
		return errReentrantMutation
	}
	t.mutating = true
	defer func() { t.mutating = false }()

	start, end, err := t.normalizeRange(start, end)
	if err != nil {
		return err
	}
	iRec, err := t.newInsertRecord(recordType, resolver, node, value)
	if err != nil {
		return t.finishInsertAudit(err)
	}
	// The defer is the panic-safety net, as in insert.
	defer iRec.releaseResolved()
	// Skip a reserved or aliased network inside the range, as insert does for
	// one inside a wider prefix. If it is the whole range, return its error.
	iRec.skipBlocked = !isPrefixRange(start, end)
	for subnet := range rangePrefixes(start, end) {
		err = t.insertPrepared(subnet, iRec)
		if err != nil {
			break
		}
	}
	return t.finishInsert(iRec, err)
}

// normalizeRange validates the bounds of a range and returns them without
// zones, as IPv4 addresses if both are IPv4 or IPv4-mapped.
func (t *Tree) normalizeRange(
	start, end netip.Addr,
) (first, last netip.Addr, err error) {
	var zero netip.Addr
	if !start.IsValid() {
		return zero, zero, errors.New("start IP is invalid")
	}
	if !end.IsValid() {
		return zero, zero, errors.New("end IP is invalid")
	}
	start = start.WithZone("")
	end = end.WithZone("")
	unmappedStart, unmappedEnd := start.Unmap(), end.Unmap()
	if unmappedStart.Is4() == unmappedEnd.Is4() {
		start, end = unmappedStart, unmappedEnd
	}
	if t.treeDepth == 32 && (!start.Is4() || !end.Is4()) {
		return zero, zero, errors.New("IPv6 ranges cannot be inserted into an IPv4 tree")
	}

	// An IPv6 range may cover all IPv4-mapped addresses, as a prefix shorter
	// than /96 can. It cannot start or end inside them.
	if start.Is4() != end.Is4() ||
		(start.Is4In6() && start != ipv4MappedFirst) ||
		(end.Is4In6() && end != ipv4MappedLast) {
		return zero, zero, errors.New("start & end IPs mix IPv4 and IPv6 addresses")
	}
	if end.Less(start) {
		return zero, zero, errors.New("start & end IPs did not give valid range")
	}
	return start, end, nil
}

// isPrefixRange reports whether [start, end] is exactly one prefix.
func isPrefixRange(start, end netip.Addr) bool {
	for subnet := range rangePrefixes(start, end) {
		return subnet.Contains(end)
	}
	return false
}

// rangePrefixes covers [start, end] with the fewest prefixes in address order.
func rangePrefixes(start, end netip.Addr) iter.Seq[netip.Prefix] {
	return func(yield func(netip.Prefix) bool) {
		// Treat both families as 128-bit integers with an exclusive upper bound.
		ip, limit := start.As16(), end.As16()
		hi, lo := binary.BigEndian.Uint64(ip[:8]), binary.BigEndian.Uint64(ip[8:])
		endLo, carry := bits.Add64(binary.BigEndian.Uint64(limit[8:]), 1, 0)
		endHi := binary.BigEndian.Uint64(limit[:8]) + carry
		addr := start
		for {
			// Trailing zeros give the largest aligned block.
			hostBits := bits.TrailingZeros64(lo)
			if lo == 0 {
				hostBits += bits.TrailingZeros64(hi)
			}

			// Limit the block to the largest power of two that fits.
			// Only the full IPv6 range has a length that wraps to zero.
			leftLo, borrow := bits.Sub64(endLo, lo, 0)
			leftHi := endHi - hi - borrow
			if leftHi != 0 {
				hostBits = min(hostBits, 64+bits.Len64(leftHi)-1)
			} else if leftLo != 0 {
				hostBits = min(hostBits, bits.Len64(leftLo)-1)
			}
			if !yield(netip.PrefixFrom(addr, addr.BitLen()-hostBits)) {
				return
			}

			if hostBits < 64 {
				lo, carry = bits.Add64(lo, 1<<hostBits, 0)
				hi += carry
			} else {
				hi += 1 << (hostBits - 64)
			}
			if lo == endLo && hi == endHi {
				return
			}
			binary.BigEndian.PutUint64(ip[8:], lo)
			if start.Is4() {
				addr = netip.AddrFrom4([4]byte(ip[12:]))
			} else {
				binary.BigEndian.PutUint64(ip[:8], hi)
				addr = netip.AddrFrom16(ip)
			}
		}
	}
}

func (t *Tree) insertStringNetwork(
	network string,
	recordType recordType,
	node nodeIndex,
) error {
	prefix, err := netip.ParsePrefix(network)
	if err != nil {
		return fmt.Errorf("parsing network (%s): %w", network, err)
	}
	return t.insert(prefix, recordType, insertResolver{}, node, nil)
}

var ipv4AliasNetworks = []string{
	"::ffff:0:0/96",
	"2001::/32",
	"2002::/16",
}

func (t *Tree) insertIPv4Aliases() error {
	ipv4Root, err := netip.ParsePrefix("::/96")
	if err != nil {
		return fmt.Errorf("parsing IPv4 root: %w", err)
	}

	ipv4RootNode := t.newNode([2]record{})

	// Make ::/96, the IPv4 root, a fixed node.
	err = t.insert(ipv4Root, recordTypeFixedNode, insertResolver{}, ipv4RootNode, nil)
	if err != nil {
		return err
	}

	for _, network := range ipv4AliasNetworks {
		err := t.insertStringNetwork(network, recordTypeAlias, ipv4RootNode)
		if err != nil {
			return err
		}
	}
	return nil
}

func (t *Tree) insertReservedNetworks() error {
	// the reserved networks are in reserved.go
	networks := reservedNetworksIPv4
	if t.ipVersion == 6 {
		networks = append(networks, reservedNetworksIPv6...)
	}

	for _, network := range networks {
		err := t.insertStringNetwork(network, recordTypeReserved, noNodeIndex)
		if err != nil {
			return err
		}
	}
	return nil
}

// Get the value for the given IP address from the tree. If the nil interface
// is returned, that means the tree does not have a value for the IP. If ip is
// invalid or cannot be looked up in this tree's IP version, the returned prefix
// is the zero value. Returned values are shared, read-only views that are equal
// to, but not necessarily the same objects as, the inserted values. Call Copy
// before modifying one.
//
// An IPv4-mapped address is looked up as IPv4. On an IPv6 tree with
// DisableIPv4Aliasing, it is looked up as IPv6 instead, as a reader of the
// written database does.
//
// See [Tree] for concurrency requirements.
func (t *Tree) Get(ip netip.Addr) (netip.Prefix, mmdbtype.DataType) {
	lookupIP, ok := t.lookupIP(ip)
	if !ok {
		return netip.Prefix{}, nil
	}
	prefixLen, r := t.getNode(t.root, lookupIP, 0)

	var value mmdbtype.DataType
	if r.recordType == recordTypeData {
		value = t.valueStore.materialize(r.value)
	}

	return t.getPrefixForAddr(ip, prefixLen), value
}

// expandTree expands compressed paths and releases their storage before writing.
func (t *Tree) expandTree() {
	t.expandPaths(t.root, 0)
	// Keep poisoned path indexes invalid across writes and later inserts.
	if !t.poisonTreeSlots {
		t.paths = nil
		t.freePaths = nil
	}
}

// invalidateFinalization clears the state that finalize caches, so the next
// write rebuilds it.
func (t *Tree) invalidateFinalization() {
	t.nodeCount = 0
	t.nodeNumbers = nil
	t.dataOrder = nil
}

// finalize prepares the tree for writing.
func (t *Tree) finalize() {
	t.expandTree()
	t.finalizeSubtrees()
}

// WriteTo writes the tree to the provided Writer. Identical search subtrees
// share serialized nodes without changing mutable-tree ownership or lookup
// behavior. Finalization expands compressed paths in the mutable tree.
// Finalization uses temporary memory. It caches the node numbering and the
// order of the record values until the next insertion. Tools that traverse
// the written search tree must support shared nodes and backward references.
//
// Neither an insertion callback nor w may call WriteTo on this tree. The writer
// must also not insert into or remove from this tree. Such calls return an error
// without making changes or writing output. The error's identity and message
// are not API guarantees. The writer may call Get synchronously or operate on
// other trees.
func (t *Tree) WriteTo(w io.Writer) (int64, error) {
	if t.mutating {
		return 0, errReentrantMutation
	}
	t.mutating = true
	// Register this first so deferred buffer flushing also stays guarded.
	defer func() { t.mutating = false }()
	if t.nodeCount == 0 {
		t.finalize()
	}

	buf := bufio.NewWriter(w)
	//nolint:errcheck // We check the error on flush the only place that matters.
	defer buf.Flush()

	usePointers := true
	dataWriter := newDataWriter(t.valueStore, usePointers)

	maxOffset, err := t.writeRecordValues(dataWriter)
	if err != nil {
		return 0, err
	}

	// Empty records hold nodeCount, and node records hold less. Check the size
	// before writing any node, so a database that does not fit writes nothing.
	maxValue := int64(t.nodeCount)
	if maxOffset >= 0 {
		maxValue += int64(len(dataSectionSeparator)) + int64(maxOffset)
	}
	recordSize, err := recordSizeFor(maxValue, t.recordSize)
	if err != nil {
		return 0, err
	}

	nextNumber := uint32(0)
	numBytes, err := t.writeSubtree(buf, t.root, dataWriter, recordSize, &nextNumber)
	if err != nil {
		return numBytes, err
	}
	if int64(nextNumber) != int64(t.nodeCount) {
		// This should only happen if there is a programming bug
		// in this library.
		return numBytes, fmt.Errorf(
			"number of nodes written (%d) doesn't match number expected (%d)",
			nextNumber,
			t.nodeCount,
		)
	}

	nb, err := buf.Write(dataSectionSeparator)
	numBytes += int64(nb)
	if err != nil {
		return numBytes, fmt.Errorf("writing data section separator: %w", err)
	}

	nb64, err := dataWriter.WriteTo(buf)
	numBytes += nb64
	if err != nil {
		return numBytes, fmt.Errorf("writing data to buffer: %w", err)
	}

	nb, err = buf.Write(metadataStartMarker)
	numBytes += int64(nb)
	if err != nil {
		return numBytes, fmt.Errorf("writing metadata start marker: %w", err)
	}

	// The metadata gets its own store, so WriteTo does not mutate the tree's
	// store and the metadata writer's offset table stays metadata-sized.
	metadataWriter := newDataWriter(newValueStore(), !t.disableMetadataPointers)
	_, err = t.writeMetadata(metadataWriter, recordSize)
	if err != nil {
		return numBytes, fmt.Errorf("writing metadata: %w", err)
	}

	nb64, err = metadataWriter.WriteTo(buf)
	numBytes += nb64
	if err != nil {
		return numBytes, fmt.Errorf("writing metadata to buffer: %w", err)
	}

	err = buf.Flush()
	if err != nil {
		return numBytes, fmt.Errorf("flushing buffer to writer: %w", err)
	}

	return numBytes, nil
}

// writeRecordValues writes the record values in the order that finalize chose,
// and returns the largest offset, or -1 if there are none. The tree walk then
// only looks up their offsets.
func (t *Tree) writeRecordValues(dw *dataWriter) (int, error) {
	maxOffset := -1
	for _, ref := range t.dataOrder {
		offset, err := dw.maybeWrite(ref)
		if err != nil {
			return 0, fmt.Errorf("writing record values: %w", err)
		}
		maxOffset = max(maxOffset, offset)
	}
	return maxOffset, nil
}

// recordSizeFor returns the record size for a database whose largest record
// value is maxValue. A recordSize of 0 chooses the smallest size that fits.
func recordSizeFor(maxValue int64, recordSize int) (int, error) {
	largest := recordSizes[len(recordSizes)-1]
	if recordSize == 0 {
		for _, size := range recordSizes {
			if maxValue < int64(1)<<size {
				return size, nil
			}
		}
		recordSize = largest
	} else if maxValue < int64(1)<<recordSize {
		return recordSize, nil
	}

	hint := "reduce the size of the database"
	if recordSize < largest {
		hint = "set RecordSize to 0 to choose the size automatically, " +
			"set a larger RecordSize, or reduce the size of the database"
	}
	return 0, fmt.Errorf(
		"exceeded record capacity: the largest record value, %d, does not fit in %d-bit records: %s",
		maxValue,
		recordSize,
		hint,
	)
}

func (t *Tree) recordValue(
	r *record,
	dataWriter *dataWriter,
) (int, error) {
	switch r.recordType {
	case recordTypeData:
		offset, ok := dataWriter.offset(r.value)
		if !ok {
			// writeRecordValues writes every record value, so this is a bug
			// in this library.
			return 0, fmt.Errorf("record value %d was not written before the search tree", r.value)
		}
		return t.nodeCount + len(dataSectionSeparator) + offset, nil
	case recordTypeEmpty, recordTypeReserved:
		return t.nodeCount, nil
	case recordTypePath:
		return 0, errors.New("compressed path record cannot be written before finalization")
	case recordTypeRetired:
		return 0, errors.New("retired record cannot be written")
	default:
		return int(t.nodeNumbers[r.nodeIndex]), nil
	}
}

func (t *Tree) copyNode(buf []byte, n *node, dataWriter *dataWriter, recordSize int) error {
	left, err := t.recordValue(&n.children[0], dataWriter)
	if err != nil {
		return err
	}
	right, err := t.recordValue(&n.children[1], dataWriter)
	if err != nil {
		return err
	}

	// WriteTo checks the largest record value before the walk, so this is a
	// bug in this library. Without the check, the encoding below would drop
	// the high bits.
	maxRecord := int64(1) << recordSize
	if int64(left) >= maxRecord || int64(right) >= maxRecord {
		return fmt.Errorf(
			"record values (%d, %d) do not fit in %d-bit records",
			left,
			right,
			recordSize,
		)
	}

	switch recordSize {
	case 24:
		buf[0] = byte((left >> 16) & 0xFF)
		buf[1] = byte((left >> 8) & 0xFF)
		buf[2] = byte(left & 0xFF)
		buf[3] = byte((right >> 16) & 0xFF)
		buf[4] = byte((right >> 8) & 0xFF)
		buf[5] = byte(right & 0xFF)
	case 28:
		buf[0] = byte((left >> 16) & 0xFF)
		buf[1] = byte((left >> 8) & 0xFF)
		buf[2] = byte(left & 0xFF)
		buf[3] = byte(((((left >> 24) & 0x0F) << 4) | (right >> 24 & 0x0F)) & 0xFF)
		buf[4] = byte((right >> 16) & 0xFF)
		buf[5] = byte((right >> 8) & 0xFF)
		buf[6] = byte(right & 0xFF)
	case 32:
		buf[0] = byte((left >> 24) & 0xFF)
		buf[1] = byte((left >> 16) & 0xFF)
		buf[2] = byte((left >> 8) & 0xFF)
		buf[3] = byte(left & 0xFF)
		buf[4] = byte((right >> 24) & 0xFF)
		buf[5] = byte((right >> 16) & 0xFF)
		buf[6] = byte((right >> 8) & 0xFF)
		buf[7] = byte(right & 0xFF)
	default:
		return fmt.Errorf("unsupported record size of %d", recordSize)
	}
	return nil
}

func (t *Tree) writeMetadata(dw *dataWriter, recordSize int) (int64, error) {
	description := make(mmdbtype.Map, len(t.description))
	for k, v := range t.description {
		description[mmdbtype.String(k)] = mmdbtype.String(v)
	}

	languages := make(mmdbtype.Slice, 0, len(t.languages))
	for _, v := range t.languages {
		languages = append(languages, mmdbtype.String(v))
	}
	if int64(t.nodeCount) > int64(math.MaxUint32) {
		return 0, fmt.Errorf("node count of %d exceeds the maximum allowed value", t.nodeCount)
	}
	metadata := mmdbtype.Map{
		"binary_format_major_version": mmdbtype.Uint16(2),
		"binary_format_minor_version": mmdbtype.Uint16(0),

		// Although it might make sense to change the type on this, there is no use
		// case where someone would reasonably pass a negative build epoch.
		//nolint:gosec // buildEpoch is validated to be non-negative
		"build_epoch":   mmdbtype.Uint64(t.buildEpoch),
		"database_type": mmdbtype.String(t.databaseType),
		"description":   description,
		//nolint:gosec // ipVersion is always 4 or 6
		"ip_version": mmdbtype.Uint16(t.ipVersion),
		"languages":  languages,
		//nolint:gosec // nodeCount is validated above
		"node_count": mmdbtype.Uint32(t.nodeCount),
		//nolint:gosec // recordSize is always 24, 28, or 32
		"record_size": mmdbtype.Uint16(recordSize),
	}
	ref, err := dw.store.intern(metadata)
	if err != nil {
		return 0, err
	}
	defer dw.store.release(ref)
	start := dw.Len()
	_, err = dw.maybeWrite(ref)
	return int64(dw.Len() - start), err
}
