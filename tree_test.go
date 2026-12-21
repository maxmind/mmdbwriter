package mmdbwriter

import (
	"bytes"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"math"
	"math/big"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/oschwald/maxminddb-golang/v2"
	"github.com/oschwald/maxminddb-golang/v2/mmdbdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/maxmind/mmdbwriter/v2/inserter"
	"github.com/maxmind/mmdbwriter/v2/internal/ctrlsize"
	"github.com/maxmind/mmdbwriter/v2/mmdbtype"
)

type testInsert struct {
	network string
	start   string
	end     string
	value   mmdbtype.DataType
}

type testInsertError struct {
	network          string
	start            string
	end              string
	value            mmdbtype.DataType
	expectedErrorMsg string
}

type testGet struct {
	ip                        string
	expectedNetwork           string
	expectedGetValue          mmdbtype.DataType
	expectedLookupValue       *any
	exceedsReaderDecodeBudget bool
}

func TestTreeInsert(t *testing.T) {
	tree, err := New(Options{
		IncludeReservedNetworks: true,
	})
	require.NoError(t, err)

	value := mmdbtype.Map{"name": mmdbtype.String("test")}
	err = tree.Insert(netip.MustParsePrefix("1.2.3.0/24"), value)
	require.NoError(t, err)

	network, got := tree.Get(netip.MustParseAddr("1.2.3.4"))
	assert.Equal(t, "1.2.3.0/24", network.String())
	assert.Equal(t, value, got)
}

// Equal fresh inputs must deduplicate without retaining a reference for each
// caller object. Replacing or removing the last record must release its value.
func TestDirectInsertReleasesReplacedValues(t *testing.T) {
	for _, method := range []string{"Insert", "InsertRange"} {
		t.Run(method, func(t *testing.T) {
			tree, err := New(Options{IPVersion: 4, IncludeReservedNetworks: true})
			require.NoError(t, err)
			prefix := netip.MustParsePrefix("1.2.3.4/32")
			insert := func(value mmdbtype.DataType) {
				t.Helper()
				if method == "InsertRange" {
					require.NoError(t, tree.InsertRange(prefix.Addr(), prefix.Addr(), value))
				} else {
					require.NoError(t, tree.Insert(prefix, value))
				}
			}
			for generation := range 3 {
				for range 16 {
					insert(
						mmdbtype.Map{"nested": mmdbtype.Map{"value": mmdbtype.Uint32(generation)}},
					)
				}
				_, dataRecord := tree.getNode(tree.root, [16]byte{1, 2, 3, 4}, 0)
				require.EqualValues(t, 1, tree.valueStore.node(dataRecord.value).refCount,
					"only the tree record should retain the input value")
				// Two maps, two keys, and one integer remain live.
				require.Equal(t, 5, liveValueNodeCount(tree.valueStore))
				require.NoError(t, tree.auditValueStore())
			}
			insert(nil)
			require.Zero(t, liveValueNodeCount(tree.valueStore))
			require.NoError(t, tree.auditValueStore())
		})
	}
}

func TestTreeInsertSplittingDataRecordMaintainsRefCounts(t *testing.T) {
	tree, err := New(Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
	})
	require.NoError(t, err)

	initialValue := mmdbtype.String("initial")
	require.NoError(t, tree.Insert(netip.MustParsePrefix("1.1.0.0/24"), initialValue))

	_, initialRecord := tree.getNode(tree.root, [16]byte{1, 1}, 0)
	initialRef := initialRecord.value
	initialRefCount := tree.valueStore.node(initialRef).refCount

	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("1.1.0.128/25"),
		mmdbtype.String("upper"),
	))
	assert.Equal(t, initialRefCount, tree.valueStore.node(initialRef).refCount)

	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("1.1.0.0/25"),
		mmdbtype.String("lower"),
	))
	assert.Equal(t, valueKindInvalid, tree.valueStore.nodes[initialRef].kind)
}

// TestFailedInsertCanRetryChangedValue verifies that a rejected value can
// be changed and retried without reusing stale data.
func TestFailedInsertCanRetryChangedValue(t *testing.T) {
	tree, err := New(Options{IPVersion: 4})
	require.NoError(t, err)

	value := mmdbtype.Map{"name": mmdbtype.String("before")}
	err = tree.Insert(netip.MustParsePrefix("10.0.0.0/8"), value)
	require.Error(t, err, "inserting into a reserved network should fail")

	value["name"] = mmdbtype.String("after")
	require.NoError(t, tree.Insert(netip.MustParsePrefix("1.2.3.0/24"), value))

	_, got := tree.Get(netip.MustParseAddr("1.2.3.4"))
	assert.Equal(t, mmdbtype.Map{"name": mmdbtype.String("after")}, got)
}

// TestWriteToDoesNotGrowValueStore pins that serialization leaves the tree's
// store untouched: metadata goes through a separate store.
func TestWriteToDoesNotGrowValueStore(t *testing.T) {
	tree := newTestTree(t, "mmdbwriter-writeto-store")
	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("1.2.3.0/24"),
		mmdbtype.Map{"name": mmdbtype.String("value")},
	))
	nodesBefore := len(tree.valueStore.nodes)
	freeBefore := len(tree.valueStore.freeRefs)

	for range 2 {
		var buf bytes.Buffer
		_, err := tree.WriteTo(&buf)
		require.NoError(t, err)
	}

	assert.Len(t, tree.valueStore.nodes, nodesBefore)
	assert.Len(t, tree.valueStore.freeRefs, freeBefore)
}

// TestPanickingInserterReleasesItsReferences pins that a panic from a
// caller-supplied inserter does not leak the insert record's references.
func TestPanickingInserterReleasesItsReferences(t *testing.T) {
	tree := newTestTree(t, "mmdbwriter-inserter-panic")
	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("1.0.0.0/25"),
		mmdbtype.Map{"name": mmdbtype.String("left")},
	))
	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("1.0.0.128/25"),
		mmdbtype.Map{"name": mmdbtype.String("right")},
	))
	liveBefore := liveValueNodeCount(tree.valueStore)

	calls := 0
	require.Panics(t, func() {
		//nolint:errcheck // the panic propagates before the return
		tree.InsertPureFunc(
			netip.MustParsePrefix("1.0.0.0/24"),
			mmdbtype.Map{"name": mmdbtype.String("new")},
			func(existing, _ mmdbtype.DataType) (mmdbtype.DataType, error) {
				calls++
				if calls == 2 {
					panic("inserter failure")
				}
				return existing, nil
			},
		)
	})

	require.NoError(t, tree.auditValueStore(),
		"the recovered panic left the store unbalanced")
	assert.Equal(t, liveBefore, liveValueNodeCount(tree.valueStore),
		"the panicking insert leaked references")
}

// TestPanickingRangeInserterReleasesItsReferences is the InsertRange variant
// of TestPanickingInserterReleasesItsReferences. It pins the range entry
// point's separate panic-safety defer.
func TestPanickingRangeInserterReleasesItsReferences(t *testing.T) {
	tree := newTestTree(t, "mmdbwriter-range-inserter-panic")
	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("1.0.0.0/25"),
		mmdbtype.Map{"name": mmdbtype.String("left")},
	))
	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("1.0.0.128/25"),
		mmdbtype.Map{"name": mmdbtype.String("right")},
	))
	liveBefore := liveValueNodeCount(tree.valueStore)

	calls := 0
	require.Panics(t, func() {
		//nolint:errcheck // the panic propagates before the return
		tree.InsertRangePureFunc(
			netip.MustParseAddr("1.0.0.0"),
			netip.MustParseAddr("1.0.0.255"),
			mmdbtype.Map{"name": mmdbtype.String("new")},
			func(existing, _ mmdbtype.DataType) (mmdbtype.DataType, error) {
				calls++
				if calls == 2 {
					panic("inserter failure")
				}
				return existing, nil
			},
		)
	})

	require.NoError(t, tree.auditValueStore(),
		"the recovered range panic left the store unbalanced")
	assert.Equal(t, liveBefore, liveValueNodeCount(tree.valueStore),
		"the panicking range insert leaked references")
}

// TestFailedInsertRangeCanRetryChangedValue covers a range that partially
// succeeds before a reserved subnet fails. A retry must use the changed data.
func TestFailedInsertRangeCanRetryChangedValue(t *testing.T) {
	tree, err := New(Options{IPVersion: 4})
	require.NoError(t, err)

	value := mmdbtype.Map{"name": mmdbtype.String("before")}
	// The first /24 succeeds; the second falls in reserved 10.0.0.0/8.
	err = tree.InsertRange(
		netip.MustParseAddr("9.255.255.0"),
		netip.MustParseAddr("10.0.0.255"),
		value,
	)
	require.Error(t, err, "a range into a reserved network should fail")

	_, got := tree.Get(netip.MustParseAddr("9.255.255.1"))
	require.Equal(t, mmdbtype.Map{"name": mmdbtype.String("before")}, got,
		"the subnet inserted before the failure should keep the original value")

	value["name"] = mmdbtype.String("after")
	require.NoError(t, tree.InsertRange(
		netip.MustParseAddr("11.0.0.0"),
		netip.MustParseAddr("11.0.0.255"),
		value,
	))

	_, got = tree.Get(netip.MustParseAddr("11.0.0.1"))
	assert.Equal(t, mmdbtype.Map{"name": mmdbtype.String("after")}, got)
	_, got = tree.Get(netip.MustParseAddr("9.255.255.1"))
	assert.Equal(t, mmdbtype.Map{"name": mmdbtype.String("before")}, got)
}

// TestLoadWithCustomInserter covers loading through a non-nil Options.Inserter,
// which materializes a view of each decoded record for the inserter.
func TestLoadWithCustomInserter(t *testing.T) {
	tree, err := New(Options{
		DatabaseType:            "mmdbwriter-load-inserter",
		Description:             map[string]string{"en": "Test database"},
		IncludeReservedNetworks: true,
		IPVersion:               4,
		RecordSize:              24,
	})
	require.NoError(t, err)
	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("1.2.3.0/24"),
		mmdbtype.Map{"base": mmdbtype.String("value")},
	))

	path := writeTempDB(t, tree)

	loaded, err := Load(path, Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
		Inserter:                inserter.TopLevelMerge,
	})
	require.NoError(t, err)

	_, got := loaded.Get(netip.MustParseAddr("1.2.3.4"))
	assert.Equal(t, mmdbtype.Map{"base": mmdbtype.String("value")}, got)
}

func TestTreeNodeBlocksGrowAndWrite(t *testing.T) {
	tree, err := New(Options{
		DatabaseType:            "Test",
		Description:             map[string]string{"en": "Test database"},
		IPVersion:               4,
		IncludeReservedNetworks: true,
	})
	require.NoError(t, err)

	addresses := make([]netip.Addr, nodeBlockSize+1)
	for i := range addresses {
		address := netip.AddrFrom4([4]byte{
			1,
			byte(i >> 16),
			byte(i >> 8),
			byte(i),
		})
		addresses[i] = address
		require.NoError(t, tree.Insert(
			netip.PrefixFrom(address, address.BitLen()),
			mmdbtype.Uint32(i),
		))
	}

	require.Greater(t, tree.nodeCountAllocated, nodeBlockSize)
	require.Greater(t, len(tree.nodeBlocks), 1)

	var buf bytes.Buffer
	_, writeErr := tree.WriteTo(&buf)
	require.NoError(t, writeErr)

	reader, err := maxminddb.OpenBytes(buf.Bytes())
	require.NoError(t, err)
	defer reader.Close()
	require.NoError(t, reader.Verify())

	for i, address := range addresses {
		var got uint32
		result := reader.Lookup(address)
		require.True(t, result.Found(), "record for %s", address)
		require.NoError(t, result.Decode(&got), "decode record for %s", address)
		assert.Equal(t, uint32(i), got, "record for %s", address)
	}
}

func TestTreeInsertPureFunc(t *testing.T) {
	tree, err := New(Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
	})
	require.NoError(t, err)

	err = tree.Insert(
		netip.MustParsePrefix("1.2.3.0/24"),
		mmdbtype.Map{"base": mmdbtype.String("value")},
	)
	require.NoError(t, err)

	err = tree.InsertPureFunc(
		netip.MustParsePrefix("1.2.3.0/25"),
		mmdbtype.Map{"extra": mmdbtype.String("value")},
		inserter.TopLevelMerge,
	)
	require.NoError(t, err)

	network, got := tree.Get(netip.MustParseAddr("1.2.3.4"))
	assert.Equal(t, "1.2.3.0/25", network.String())
	assert.Equal(t, mmdbtype.Map{
		"base":  mmdbtype.String("value"),
		"extra": mmdbtype.String("value"),
	}, got)
}

func TestTreeInsertPureFuncMemoizesDistinctExistingValues(t *testing.T) {
	tree, err := New(Options{IPVersion: 4, IncludeReservedNetworks: true})
	require.NoError(t, err)
	for index, value := range []mmdbtype.String{"a", "b", "a", "b"} {
		//nolint:gosec // index is bounded by the four-element literal
		prefix := netip.PrefixFrom(netip.AddrFrom4([4]byte{1, 2, 3, byte(index * 64)}), 26)
		require.NoError(t, tree.Insert(prefix, value))
	}

	calls := map[mmdbtype.String]int{}
	err = tree.InsertPureFunc(
		netip.MustParsePrefix("1.2.3.0/24"),
		mmdbtype.String("new"),
		func(existing, newValue mmdbtype.DataType) (mmdbtype.DataType, error) {
			calls[existing.(mmdbtype.String)]++
			return newValue, nil
		},
	)
	require.NoError(t, err)
	assert.Equal(t, map[mmdbtype.String]int{"a": 1, "b": 1}, calls)
	for index := range 4 {
		//nolint:gosec // index is bounded by the four-iteration loop
		_, value := tree.Get(netip.AddrFrom4([4]byte{1, 2, 3, byte(index * 64)}))
		assert.Equal(t, mmdbtype.String("new"), value)
	}

	// Two distinct existing values promote the memo to its map form, so this
	// also pins that releaseResolved drains every entry rather than the first.
	// The four covered records now share one value and merge back into a single
	// record, so exactly one live value with one reference should remain.
	live := 0
	for ref := range tree.valueStore.nodes {
		if tree.valueStore.nodes[ref].kind == valueKindInvalid {
			continue
		}
		live++
		assert.EqualValues(t, 1, tree.valueStore.nodes[ref].refCount,
			"the memo held references after the insert finished")
	}
	assert.Equal(t, 1, live, "the memo retained replaced values")
}

func TestTreeInsertPureFuncReleasesMemoAfterPartialError(t *testing.T) {
	tree, err := New(Options{IPVersion: 4, IncludeReservedNetworks: true})
	require.NoError(t, err)
	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("1.2.3.0/25"),
		mmdbtype.String("first"),
	))
	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("1.2.3.128/25"),
		mmdbtype.String("second"),
	))

	insertErr := errors.New("insert failed")
	result := mmdbtype.String("resolved")
	err = tree.InsertPureFunc(
		netip.MustParsePrefix("1.2.3.0/24"),
		mmdbtype.String("new"),
		func(existing, _ mmdbtype.DataType) (mmdbtype.DataType, error) {
			if existing == mmdbtype.String("second") {
				return nil, insertErr
			}
			return result, nil
		},
	)
	require.ErrorIs(t, err, insertErr)

	_, storedRecord := tree.getNode(tree.root, [16]byte{1, 2, 3, 0}, 0)
	require.Equal(t, recordTypeData, storedRecord.recordType)
	require.Equal(t, result, tree.valueStore.materialize(storedRecord.value))
	assert.Equal(
		t,
		uint32(1),
		tree.valueStore.node(storedRecord.value).refCount,
		"only the inserted record should hold a reference after the memo is released",
	)

	_, got := tree.Get(netip.MustParseAddr("1.2.3.1"))
	assert.Equal(t, result, got)
	_, got = tree.Get(netip.MustParseAddr("1.2.3.129"))
	assert.Equal(t, mmdbtype.String("second"), got)
}

func TestTreeInsertFuncEvaluatesOrdinaryFuncForEveryRecord(t *testing.T) {
	tree, err := New(Options{IPVersion: 4, IncludeReservedNetworks: true})
	require.NoError(t, err)
	for index, value := range []mmdbtype.String{"a", "b", "a", "b"} {
		//nolint:gosec // index is bounded by the four-iteration loop
		prefix := netip.PrefixFrom(netip.AddrFrom4([4]byte{1, 2, 3, byte(index * 64)}), 26)
		require.NoError(t, tree.Insert(prefix, value))
	}

	calls := 0
	err = tree.InsertFunc(
		netip.MustParsePrefix("1.2.3.0/24"),
		mmdbtype.String("new"),
		inserter.Func(func(_, _ mmdbtype.DataType, _ inserter.Metadata) (mmdbtype.DataType, error) {
			calls++
			//nolint:gosec // calls is bounded by the four covered records
			return mmdbtype.Uint32(calls), nil
		}),
	)
	require.NoError(t, err)
	assert.Equal(t, 4, calls)

	values := map[mmdbtype.DataType]struct{}{}
	for index := range 4 {
		//nolint:gosec // index is bounded by the four-iteration loop
		_, value := tree.Get(netip.AddrFrom4([4]byte{1, 2, 3, byte(index * 64)}))
		values[value] = struct{}{}
	}
	assert.Len(t, values, 4)
}

func TestTreeOptionsInserter(t *testing.T) {
	tree, err := New(Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
		Inserter:                inserter.TopLevelMerge,
	})
	require.NoError(t, err)

	err = tree.Insert(
		netip.MustParsePrefix("1.2.3.0/24"),
		mmdbtype.Map{"base": mmdbtype.String("value")},
	)
	require.NoError(t, err)

	err = tree.Insert(
		netip.MustParsePrefix("1.2.3.0/25"),
		mmdbtype.Map{"extra": mmdbtype.String("value")},
	)
	require.NoError(t, err)

	network, got := tree.Get(netip.MustParseAddr("1.2.3.4"))
	assert.Equal(t, "1.2.3.0/25", network.String())
	assert.Equal(t, mmdbtype.Map{
		"base":  mmdbtype.String("value"),
		"extra": mmdbtype.String("value"),
	}, got)

	network, got = tree.Get(netip.MustParseAddr("1.2.3.200"))
	assert.Equal(t, "1.2.3.128/25", network.String())
	assert.Equal(t, mmdbtype.Map{"base": mmdbtype.String("value")}, got)
}

func TestTreeRejectsNilInserterFunc(t *testing.T) {
	tree, err := New(Options{IPVersion: 4, IncludeReservedNetworks: true})
	require.NoError(t, err)

	var insertFunc inserter.Func
	var pureFunc inserter.PureFunc
	prefix := netip.MustParsePrefix("1.2.3.0/24")
	start := netip.MustParseAddr("1.2.3.1")
	end := netip.MustParseAddr("1.2.3.2")
	value := mmdbtype.String("value")

	require.ErrorIs(t, tree.InsertFunc(prefix, value, insertFunc), errNilInserterFunc)
	require.ErrorIs(t, tree.InsertPureFunc(prefix, value, pureFunc), errNilInserterFunc)
	require.ErrorIs(
		t,
		tree.InsertRangeFunc(start, end, value, insertFunc),
		errNilInserterFunc,
	)
	require.ErrorIs(
		t,
		tree.InsertRangePureFunc(start, end, value, pureFunc),
		errNilInserterFunc,
	)
}

func TestTreeInsertFuncErrorDoesNotMutateEmptySiblingRecord(t *testing.T) {
	tree, err := New(Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
	})
	require.NoError(t, err)

	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("1.2.3.0/24"),
		mmdbtype.String("neighbor"),
	))

	insertErr := errors.New("insert failed")
	err = tree.InsertFunc(
		netip.MustParsePrefix("1.2.2.0/24"),
		mmdbtype.String("value"),
		inserter.Func(func(_, _ mmdbtype.DataType, _ inserter.Metadata) (mmdbtype.DataType, error) {
			return nil, insertErr
		}),
	)
	require.ErrorIs(t, err, insertErr)

	require.NotPanics(t, func() {
		_, got := tree.Get(netip.MustParseAddr("1.2.2.4"))
		assert.Nil(t, got)
	})

	buf := &bytes.Buffer{}
	_, err = tree.WriteTo(buf)
	require.NoError(t, err)
}

func TestTreeInsertFuncErrorLeavesExistingRecordUnchanged(t *testing.T) {
	tree, err := New(Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
	})
	require.NoError(t, err)

	prefix := netip.MustParsePrefix("1.2.3.0/24")
	base := mmdbtype.Map{"base": mmdbtype.String("value")}
	require.NoError(t, tree.Insert(prefix, base))

	insertErr := errors.New("insert failed")
	err = tree.InsertFunc(
		prefix,
		mmdbtype.Map{"extra": mmdbtype.String("value")},
		inserter.Func(func(_, _ mmdbtype.DataType, _ inserter.Metadata) (mmdbtype.DataType, error) {
			return nil, insertErr
		}),
	)
	require.ErrorIs(t, err, insertErr)

	network, got := tree.Get(netip.MustParseAddr("1.2.3.4"))
	assert.Equal(t, prefix, network)
	assert.Equal(t, base, got)
}

func TestTreeInsertFuncReturnsErrorForNilUint128Result(t *testing.T) {
	tests := []struct {
		name          string
		existing      func(mmdbtype.Uint128) mmdbtype.DataType
		result        func(*mmdbtype.Uint128) mmdbtype.DataType
		expectedError string
	}{
		{
			name: "direct",
			existing: func(value mmdbtype.Uint128) mmdbtype.DataType {
				return value
			},
			result: func(value *mmdbtype.Uint128) mmdbtype.DataType {
				return value
			},
			expectedError: "cannot intern a nil *mmdbtype.Uint128",
		},
		{
			name: "nested",
			existing: func(value mmdbtype.Uint128) mmdbtype.DataType {
				return mmdbtype.Map{"value": value}
			},
			result: func(value *mmdbtype.Uint128) mmdbtype.DataType {
				return mmdbtype.Map{"value": value}
			},
			expectedError: `interning value for map key "value": cannot intern a nil *mmdbtype.Uint128`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tree, err := New(Options{IPVersion: 4, IncludeReservedNetworks: true})
			require.NoError(t, err)

			value := mmdbtype.Uint128{Low: 42}
			existing := test.existing(value)
			prefix := netip.MustParsePrefix("1.2.3.0/24")
			require.NoError(t, tree.Insert(prefix, existing))

			var nilUint128 *mmdbtype.Uint128
			err = tree.InsertFunc(
				prefix,
				nil,
				inserter.Func(
					func(_, _ mmdbtype.DataType, _ inserter.Metadata) (mmdbtype.DataType, error) {
						return test.result(nilUint128), nil
					},
				),
			)
			require.EqualError(t, err, test.expectedError)

			_, got := tree.Get(netip.MustParseAddr("1.2.3.4"))
			assert.Equal(t, existing, got)
		})
	}
}

func TestTreeInsertCompressedPathBeforeFinalize(t *testing.T) {
	tree, err := New(Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
	})
	require.NoError(t, err)

	base := mmdbtype.Map{"name": mmdbtype.String("base")}
	require.NoError(t, tree.Insert(netip.MustParsePrefix("11.0.0.0/8"), base))
	assert.Equal(t, 1, tree.nodeCountAllocated)

	network, got := tree.Get(netip.MustParseAddr("11.1.2.3"))
	assert.Equal(t, "11.0.0.0/8", network.String())
	assert.Equal(t, base, got)

	missAddress := netip.MustParseAddr("12.1.2.3")
	expectedMissPrefix := netip.MustParsePrefix("12.0.0.0/6")
	network, got = tree.Get(missAddress)
	assert.Equal(t, expectedMissPrefix, network)
	assert.Nil(t, got)

	tree.finalize()
	network, got = tree.Get(missAddress)
	assert.Equal(t, expectedMissPrefix, network)
	assert.Nil(t, got)

	specific := mmdbtype.Map{"name": mmdbtype.String("specific")}
	require.NoError(t, tree.Insert(netip.MustParsePrefix("11.2.0.0/16"), specific))

	network, got = tree.Get(netip.MustParseAddr("11.2.3.4"))
	assert.Equal(t, "11.2.0.0/16", network.String())
	assert.Equal(t, specific, got)

	_, got = tree.Get(netip.MustParseAddr("11.3.3.4"))
	assert.Equal(t, base, got)
}

func TestTreeInsertInvalid(t *testing.T) {
	tree, err := New(Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
	})
	require.NoError(t, err)

	err = tree.Insert(netip.Prefix{}, mmdbtype.Map{})
	require.EqualError(t, err, "prefix is invalid")
}

func TestTreeInsertMasksPrefix(t *testing.T) {
	tree, err := New(Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
	})
	require.NoError(t, err)

	value := mmdbtype.String("value")
	err = tree.Insert(netip.PrefixFrom(netip.MustParseAddr("1.2.3.4"), 24), value)
	require.NoError(t, err)

	network, got := tree.Get(netip.MustParseAddr("1.2.3.5"))
	assert.Equal(t, netip.MustParsePrefix("1.2.3.0/24"), network)
	assert.Equal(t, value, got)
}

func TestTreeInsertIPv4MappedPrefix(t *testing.T) {
	tests := []struct {
		name string
		opts Options
	}{
		{
			name: "IPv6 tree",
			opts: Options{IncludeReservedNetworks: true},
		},
		{
			name: "IPv4 tree",
			opts: Options{
				IPVersion:               4,
				IncludeReservedNetworks: true,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tree, err := New(test.opts)
			require.NoError(t, err)

			value := mmdbtype.String("value")
			err = tree.Insert(netip.MustParsePrefix("::ffff:1.2.3.0/120"), value)
			require.NoError(t, err)

			network, got := tree.Get(netip.MustParseAddr("1.2.3.1"))
			assert.Equal(t, netip.MustParsePrefix("1.2.3.0/24"), network)
			assert.Equal(t, value, got)
		})
	}
}

func TestTreeInsertIPv4MappedPrefixShorterThan96(t *testing.T) {
	tree, err := New(Options{IncludeReservedNetworks: true})
	require.NoError(t, err)

	err = tree.Insert(
		netip.PrefixFrom(netip.MustParseAddr("::ffff:1.2.3.4"), 95),
		mmdbtype.String("value"),
	)
	require.EqualError(t, err, "IPv4-mapped prefixes shorter than /96 cannot be inserted")
}

func TestTreeNormalizeLoadPrefixIPv4Mapped(t *testing.T) {
	tree, err := New(Options{IncludeReservedNetworks: true})
	require.NoError(t, err)

	prefix, err := tree.normalizeLoadPrefix(netip.MustParsePrefix("::ffff:1.2.3.0/120"))
	require.NoError(t, err)
	assert.Equal(t, netip.MustParsePrefix("1.2.3.0/24"), prefix)

	_, err = tree.normalizeLoadPrefix(
		netip.PrefixFrom(netip.MustParseAddr("::ffff:1.2.3.4"), 95),
	)
	require.EqualError(
		t,
		err,
		"normalizing loaded network ::ffff:1.2.3.4/95: IPv4-mapped prefixes shorter than /96 cannot be inserted",
	)

	_, err = tree.normalizeLoadPrefix(netip.Prefix{})
	require.EqualError(t, err, "loaded prefix is invalid")
}

func TestTreeInsertIPv6IntoIPv4Tree(t *testing.T) {
	tree, err := New(Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
	})
	require.NoError(t, err)

	err = tree.Insert(
		netip.MustParsePrefix("2001:db8::/32"),
		mmdbtype.String("value"),
	)
	require.EqualError(t, err, "IPv6 prefixes cannot be inserted into an IPv4 tree")

	err = tree.InsertRange(
		netip.MustParseAddr("2001:db8::1"),
		netip.MustParseAddr("2001:db8::1"),
		mmdbtype.String("value"),
	)
	require.EqualError(t, err, "IPv6 ranges cannot be inserted into an IPv4 tree")

	err = tree.InsertRange(netip.Addr{}, netip.MustParseAddr("1.2.3.4"), mmdbtype.String("value"))
	require.EqualError(t, err, "start IP is invalid")
}

func TestTreeInsertRangeInvalidBounds(t *testing.T) {
	tree, err := New(Options{IncludeReservedNetworks: true})
	require.NoError(t, err)

	tests := []struct {
		name          string
		start         netip.Addr
		end           netip.Addr
		expectedError string
	}{
		{
			name:          "invalid end",
			start:         netip.MustParseAddr("1.2.3.4"),
			expectedError: "end IP is invalid",
		},
		{
			name:          "reversed range",
			start:         netip.MustParseAddr("1.2.3.5"),
			end:           netip.MustParseAddr("1.2.3.4"),
			expectedError: "start & end IPs did not give valid range",
		},
		{
			name:          "mixed address families",
			start:         netip.MustParseAddr("1.2.3.4"),
			end:           netip.MustParseAddr("2001:db8::1"),
			expectedError: "start & end IPs mix IPv4 and IPv6 addresses",
		},
		{
			name:          "end inside IPv4-mapped space",
			start:         netip.MustParseAddr("::1"),
			end:           netip.MustParseAddr("::ffff:1.2.3.4"),
			expectedError: "start & end IPs mix IPv4 and IPv6 addresses",
		},
		{
			name:          "start inside IPv4-mapped space",
			start:         netip.MustParseAddr("::ffff:1.2.3.4"),
			end:           netip.MustParseAddr("::1:0:0:0"),
			expectedError: "start & end IPs mix IPv4 and IPv6 addresses",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := tree.InsertRange(test.start, test.end, mmdbtype.String("value"))
			require.EqualError(t, err, test.expectedError)
		})
	}
}

func TestTreeInsertRangeIgnoresZones(t *testing.T) {
	start := netip.MustParseAddr("2001:db8::1")
	end := netip.MustParseAddr("2001:db8::6")
	insert := func(start, end netip.Addr) []byte {
		t.Helper()
		tree, err := New(Options{BuildEpoch: 1, IncludeReservedNetworks: true})
		require.NoError(t, err)
		require.NoError(t, tree.InsertRange(start, end, mmdbtype.String("value")))
		return writeTreeBytes(t, tree)
	}
	want := insert(start, end)
	require.Equal(t, want, insert(start.WithZone("eth0"), end))
	require.Equal(t, want, insert(start, end.WithZone("eth1")))

	// Equal addresses compare by zone, so a zoned start sorts after the end.
	require.Equal(t, insert(start, start), insert(start.WithZone("eth0"), start))
}

func TestTreeInsertRangeCoversIPv4MappedSpace(t *testing.T) {
	value := mmdbtype.String("value")
	ipv4 := mmdbtype.String("ipv4")
	for _, test := range []struct {
		start    string
		end      string
		inside   string
		wantIPv4 mmdbtype.DataType
	}{
		// This range also covers ::/96, where the tree stores IPv4.
		{"::1", "::ffff:ffff:ffff", "::fffe:0:1", value},
		{"::ffff:0:0", "::1:0:0:0", "::1:0:0:0", ipv4},
	} {
		for _, disableAliasing := range []bool{false, true} {
			name := fmt.Sprintf("%s-%s/%t", test.start, test.end, disableAliasing)
			t.Run(name, func(t *testing.T) {
				tree, err := New(Options{
					DisableIPv4Aliasing:     disableAliasing,
					IncludeReservedNetworks: true,
				})
				require.NoError(t, err)
				require.NoError(t, tree.Insert(netip.MustParsePrefix("128.0.0.0/1"), ipv4))
				require.NoError(t, tree.InsertRange(
					netip.MustParseAddr(test.start),
					netip.MustParseAddr(test.end),
					value,
				))

				_, got := tree.Get(netip.MustParseAddr(test.inside))
				require.Equal(t, value, got)
				_, got = tree.Get(netip.MustParseAddr("128.0.0.1"))
				require.Equal(t, test.wantIPv4, got)
			})
		}
	}
}

func TestTreeInsertRangeReportsIPv4MappedSubnetAsIPv6(t *testing.T) {
	tree, err := New(Options{DisableIPv4Aliasing: true, IncludeReservedNetworks: true})
	require.NoError(t, err)

	var inserted []string
	err = tree.InsertRangeFunc(
		netip.MustParseAddr("::ffff:0:0"),
		netip.MustParseAddr("::1:0:0:0"),
		mmdbtype.String("value"),
		func(_, value mmdbtype.DataType, metadata inserter.Metadata) (mmdbtype.DataType, error) {
			inserted = append(inserted, metadata.InsertedNetwork.String())
			return value, nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, []string{"::ffff:0.0.0.0/96", "::1:0:0:0/128"}, inserted)
}

func TestTreeInsertRangeIPv4MappedEndpoints(t *testing.T) {
	tree, err := New(Options{IncludeReservedNetworks: true})
	require.NoError(t, err)
	require.NoError(t, tree.InsertRange(
		netip.MustParseAddr("::ffff:1.2.3.0"),
		netip.MustParseAddr("1.2.3.255"),
		mmdbtype.String("value"),
	))
	network, value := tree.Get(netip.MustParseAddr("1.2.3.4"))
	require.Equal(t, netip.MustParsePrefix("1.2.3.0/24"), network)
	require.Equal(t, mmdbtype.String("value"), value)
}

func TestTreeInsertRangeSkipsReservedNetworks(t *testing.T) {
	value := mmdbtype.String("value")
	// 10.0.0.0/8 is one of the range's subnets for the first end only.
	for _, end := range []string{"11.0.0.5", "12.0.0.5"} {
		t.Run(end, func(t *testing.T) {
			tree, err := New(Options{})
			require.NoError(t, err)
			require.NoError(t, tree.InsertRange(
				netip.MustParseAddr("9.0.0.1"),
				netip.MustParseAddr(end),
				value,
			))
			for addr, want := range map[string]mmdbtype.DataType{
				"9.0.0.1":  value,
				"10.0.0.1": nil,
				"11.0.0.1": value,
			} {
				_, got := tree.Get(netip.MustParseAddr(addr))
				require.Equal(t, want, got, addr)
			}
		})
	}
}

func TestTreeInsertRangeSkipsAliasedNetworks(t *testing.T) {
	tree, err := New(Options{IncludeReservedNetworks: true})
	require.NoError(t, err)

	var inserted []string
	err = tree.InsertRangeFunc(
		netip.MustParseAddr("2001:ffff:ffff:ffff:ffff:ffff:ffff:ffff"),
		netip.MustParseAddr("2003::"),
		mmdbtype.String("value"),
		func(_, value mmdbtype.DataType, metadata inserter.Metadata) (mmdbtype.DataType, error) {
			inserted = append(inserted, metadata.InsertedNetwork.String())
			return value, nil
		},
	)
	require.NoError(t, err)
	require.Equal(
		t,
		[]string{"2001:ffff:ffff:ffff:ffff:ffff:ffff:ffff/128", "2003::/128"},
		inserted,
	)
}

func TestTreeInsertRangeReturnsCallbackNetworkError(t *testing.T) {
	tree, err := New(Options{IncludeReservedNetworks: true})
	require.NoError(t, err)

	// The callback's error has the shape of an error for a skipped network.
	network := netip.MustParsePrefix("10.0.0.0/8")
	callbackErr := &ReservedNetworkError{InsertedNetwork: network, ReservedNetwork: network}
	err = tree.InsertRangeFunc(
		netip.MustParseAddr("9.0.0.1"),
		netip.MustParseAddr("11.0.0.5"),
		mmdbtype.String("value"),
		func(mmdbtype.DataType, mmdbtype.DataType, inserter.Metadata) (mmdbtype.DataType, error) {
			return nil, callbackErr
		},
	)
	require.ErrorIs(t, err, callbackErr)
}

func TestTreeInsertRangeIntoReservedNetwork(t *testing.T) {
	for _, test := range []struct {
		name  string
		start string
		end   string
	}{
		{"whole network", "10.0.0.0", "10.255.255.255"},
		{"end inside", "9.0.0.0", "10.0.0.5"},
		{"start inside", "10.0.0.5", "11.0.0.0"},
	} {
		t.Run(test.name, func(t *testing.T) {
			tree, err := New(Options{})
			require.NoError(t, err)
			err = tree.InsertRange(
				netip.MustParseAddr(test.start),
				netip.MustParseAddr(test.end),
				mmdbtype.String("value"),
			)
			var reserved *ReservedNetworkError
			require.ErrorAs(t, err, &reserved)
			require.Equal(t, netip.MustParsePrefix("10.0.0.0/8"), reserved.ReservedNetwork)
		})
	}
}

func TestTreeInsertRangePureFuncNonPrefixAligned(t *testing.T) {
	tree, err := New(Options{IPVersion: 4, IncludeReservedNetworks: true})
	require.NoError(t, err)

	base := mmdbtype.Map{"base": mmdbtype.String("value")}
	merged := mmdbtype.Map{
		"base":  mmdbtype.String("value"),
		"extra": mmdbtype.String("value"),
	}
	require.NoError(t, tree.Insert(netip.MustParsePrefix("1.2.3.0/24"), base))
	require.NoError(t, tree.InsertRangePureFunc(
		netip.MustParseAddr("1.2.3.10"),
		netip.MustParseAddr("1.2.3.20"),
		mmdbtype.Map{"extra": mmdbtype.String("value")},
		inserter.TopLevelMerge,
	))

	for _, test := range []struct {
		address  string
		expected mmdbtype.Map
	}{
		{address: "1.2.3.9", expected: base},
		{address: "1.2.3.10", expected: merged},
		{address: "1.2.3.20", expected: merged},
		{address: "1.2.3.21", expected: base},
	} {
		_, got := tree.Get(netip.MustParseAddr(test.address))
		assert.Equal(t, test.expected, got, test.address)
	}
}

func TestTreeInsertRangePureFuncMemoizesAcrossSubnets(t *testing.T) {
	tree, err := New(Options{IPVersion: 4, IncludeReservedNetworks: true})
	require.NoError(t, err)

	oldValue := mmdbtype.String("old")
	newValue := mmdbtype.String("new")
	require.NoError(t, tree.Insert(netip.MustParsePrefix("1.2.3.0/24"), oldValue))

	calls := 0
	err = tree.InsertRangePureFunc(
		netip.MustParseAddr("1.2.3.1"),
		netip.MustParseAddr("1.2.3.254"),
		newValue,
		func(existing, replacement mmdbtype.DataType) (mmdbtype.DataType, error) {
			calls++
			assert.Equal(t, oldValue, existing)
			return replacement, nil
		},
	)
	require.NoError(t, err)
	assert.Equal(t, 1, calls)

	for _, address := range []string{"1.2.3.0", "1.2.3.255"} {
		_, got := tree.Get(netip.MustParseAddr(address))
		assert.Equal(t, oldValue, got, address)
	}
	for _, address := range []string{"1.2.3.1", "1.2.3.128", "1.2.3.254"} {
		_, got := tree.Get(netip.MustParseAddr(address))
		assert.Equal(t, newValue, got, address)
	}
}

func TestTreeInsertIPv4TreeReservedNetworkError(t *testing.T) {
	tree, err := New(Options{IPVersion: 4})
	require.NoError(t, err)

	err = tree.Insert(netip.MustParsePrefix("10.0.0.1/32"), mmdbtype.String("value"))
	require.EqualError(
		t,
		err,
		"attempt to insert 10.0.0.1/32 into 10.0.0.0/8, which is a reserved network",
	)

	var reservedErr *ReservedNetworkError
	require.ErrorAs(t, err, &reservedErr)
	assert.Equal(t, netip.MustParsePrefix("10.0.0.1/32"), reservedErr.InsertedNetwork)
	assert.Equal(t, netip.MustParsePrefix("10.0.0.0/8"), reservedErr.ReservedNetwork)
}

func TestTreeGetIPv4AddressForShortIPv6Prefix(t *testing.T) {
	tree, err := New(Options{
		DisableIPv4Aliasing:     true,
		IncludeReservedNetworks: true,
	})
	require.NoError(t, err)

	value := mmdbtype.String("value")
	require.NoError(t, tree.Insert(netip.MustParsePrefix("::/90"), value))

	network, got := tree.Get(netip.MustParseAddr("1.2.3.4"))
	assert.Equal(t, netip.MustParsePrefix("::/90"), network)
	assert.Equal(t, value, got)
}

func TestTreeGetInvalidOrWrongFamilyReturnsZeroPrefix(t *testing.T) {
	tree, err := New(Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
	})
	require.NoError(t, err)

	network, got := tree.Get(netip.Addr{})
	assert.Equal(t, netip.Prefix{}, network)
	assert.Nil(t, got)

	network, got = tree.Get(netip.MustParseAddr("2001:db8::1"))
	assert.Equal(t, netip.Prefix{}, network)
	assert.Nil(t, got)
}

func TestLoadKeepsIPv4MappedRecordsWithoutIPv4Aliasing(t *testing.T) {
	opts := Options{DisableIPv4Aliasing: true, IncludeReservedNetworks: true}
	tree, err := New(opts)
	require.NoError(t, err)
	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("1.2.3.0/24"),
		mmdbtype.String("ipv4"),
	))
	// This range covers ::ffff:0:0/96 but not ::/96, where the tree stores
	// IPv4.
	require.NoError(t, tree.InsertRange(
		netip.MustParseAddr("::fffe:0:1"),
		netip.MustParseAddr("::1:0:0:5"),
		mmdbtype.String("mapped"),
	))

	loaded, err := Load(writeTempDB(t, tree), opts)
	require.NoError(t, err)

	for _, tr := range []*Tree{tree, loaded} {
		_, got := tr.Get(netip.MustParseAddr("1.2.3.4"))
		assert.Equal(t, mmdbtype.String("ipv4"), got)
		_, got = tr.Get(netip.MustParseAddr("::ffff:1.2.3.4"))
		assert.Equal(t, mmdbtype.String("mapped"), got)
	}
}

func TestLoadWrapsInsertErrorWithNetwork(t *testing.T) {
	tree, err := New(Options{
		DisableIPv4Aliasing:     true,
		IncludeReservedNetworks: true,
	})
	require.NoError(t, err)

	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("2001:db8::/32"),
		mmdbtype.String("value"),
	))

	path := writeTempDB(t, tree)

	_, err = Load(path, Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "loading network 2001:db8::/32")
	assert.Contains(t, err.Error(), path)
	assert.Contains(t, err.Error(), "IPv6 prefixes cannot be inserted into an IPv4 tree")
}

func TestLoadChecksIteratorErrorBeforeOffsetCache(t *testing.T) {
	tree, err := New(Options{
		DatabaseType:            "mmdbwriter-load-corrupt",
		IncludeReservedNetworks: true,
		IPVersion:               4,
		RecordSize:              24,
	})
	require.NoError(t, err)

	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("0.0.0.0/1"),
		mmdbtype.String("first"),
	))
	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("128.0.0.0/1"),
		mmdbtype.String("second"),
	))

	buf := &bytes.Buffer{}
	_, err = tree.WriteTo(buf)
	require.NoError(t, err)

	dbBytes := append([]byte(nil), buf.Bytes()...)
	// Record size 24 stores the root node as three bytes per child. Corrupt
	// the right child pointer so its iterator result has Err set and Offset 0.
	dbBytes[3], dbBytes[4], dbBytes[5] = 0xFF, 0xFF, 0xFF

	path := writeTempFile(t, dbBytes)

	_, err = Load(path, Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "loading network 128.0.0.0/1")
	assert.Contains(t, err.Error(), path)
	assert.Contains(t, err.Error(), "search tree is corrupt")
}

func TestLoadDecodeErrorIncludesNetwork(t *testing.T) {
	tree, err := New(Options{
		DatabaseType:            "mmdbwriter-load-corrupt-data",
		Description:             map[string]string{"en": "Test database"},
		IncludeReservedNetworks: true,
		IPVersion:               4,
		RecordSize:              24,
	})
	require.NoError(t, err)

	prefix := netip.MustParsePrefix("1.2.3.0/24")
	require.NoError(t, tree.Insert(prefix, mmdbtype.String("value")))

	var buf bytes.Buffer
	_, writeErr := tree.WriteTo(&buf)
	require.NoError(t, writeErr)

	dbBytes := append([]byte(nil), buf.Bytes()...)
	nodeSize := 2 * tree.recordSize / 8
	dataStart := tree.nodeCount*nodeSize + len(dataSectionSeparator)
	// Extended type 16 is validly encoded but unsupported by the unmarshaler.
	dbBytes[dataStart], dbBytes[dataStart+1] = 0, 9

	path := writeTempFile(t, dbBytes)

	_, err = Load(path, Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unmarshaling record for network 1.2.3.0/24")
	assert.Contains(t, err.Error(), path)
	assert.Contains(t, err.Error(), "unsupported data type Unknown(16) at offset 0")
}

// TestStoreDecoderCachesOffsets pins that a repeated source offset hits the
// decoder's cache: the second decode of the same record does no hashing,
// which re-interning the record by content could not avoid.
func TestStoreDecoderCachesOffsets(t *testing.T) {
	tree, err := New(Options{
		DatabaseType:            "mmdbwriter-decoder-cache",
		Description:             map[string]string{"en": "Test database"},
		IncludeReservedNetworks: true,
		IPVersion:               4,
		RecordSize:              24,
	})
	require.NoError(t, err)
	value := mmdbtype.Map{"shared": mmdbtype.String("value")}
	require.NoError(t, tree.Insert(netip.MustParsePrefix("1.1.1.0/24"), value))
	require.NoError(t, tree.Insert(netip.MustParsePrefix("2.2.2.0/24"), value))

	var buf bytes.Buffer
	_, writeErr := tree.WriteTo(&buf)
	require.NoError(t, writeErr)

	reader, err := maxminddb.OpenBytes(buf.Bytes())
	require.NoError(t, err)
	defer reader.Close()

	hashCount := 0
	seed := maphash.MakeSeed()
	store := newValueStoreWithHash(func(b []byte) uint64 {
		hashCount++
		return maphash.Bytes(seed, b)
	})
	decoder := newStoreDecoder(store)
	defer decoder.close()

	var refs []valueRef
	for res := range reader.Networks() {
		require.NoError(t, res.Err())
		require.NoError(t, res.Decode(decoder))
		refs = append(refs, decoder.takeResult())
	}
	require.Len(t, refs, 2)
	assert.Equal(t, refs[0], refs[1])

	hashesAfterFirst := hashCount
	// Decode the same record once more; the offset cache must answer it.
	for res := range reader.Networks() {
		require.NoError(t, res.Err())
		require.NoError(t, res.Decode(decoder))
		store.release(decoder.takeResult())
		break
	}
	assert.Equal(t, hashesAfterFirst, hashCount,
		"a cached offset was re-interned by content")

	for _, ref := range refs {
		store.release(ref)
	}
}

// TestInsertFuncReceivesCallerValueUninterned pins that an inserter receives
// the caller's value as passed, without the tree interning it first: the
// input here is unstorable, so interning it would fail the insert.
func TestInsertFuncReceivesCallerValueUninterned(t *testing.T) {
	tree := newTestTree(t, "mmdbwriter-uninterned")

	input := mmdbtype.Pointer(7)
	require.NoError(t, tree.InsertFunc(
		netip.MustParsePrefix("1.2.3.0/24"),
		input,
		func(_, newValue mmdbtype.DataType, _ inserter.Metadata) (mmdbtype.DataType, error) {
			require.Equal(t, input, newValue)
			return mmdbtype.String("value"), nil
		},
	))

	_, got := tree.Get(netip.MustParseAddr("1.2.3.4"))
	assert.Equal(t, mmdbtype.String("value"), got)
}

// TestLoadRoundTripsSmallUnsignedTypes covers the decoder branches for uint16
// and uint32, which the all-types fixture stores as uint64.
func TestLoadRoundTripsSmallUnsignedTypes(t *testing.T) {
	value := mmdbtype.Map{
		"uint16": mmdbtype.Uint16(0x64),
		"uint32": mmdbtype.Uint32(0x10000000),
	}
	tree, err := New(Options{
		BuildEpoch:              123456789,
		DatabaseType:            "mmdbwriter-load-small-uints",
		Description:             map[string]string{"en": "Test database"},
		IncludeReservedNetworks: true,
		IPVersion:               4,
		RecordSize:              24,
	})
	require.NoError(t, err)
	require.NoError(t, tree.Insert(netip.MustParsePrefix("1.2.3.0/24"), value))

	var buf bytes.Buffer
	_, writeErr := tree.WriteTo(&buf)
	require.NoError(t, writeErr)

	path := writeTempFile(t, buf.Bytes())

	loaded, err := Load(path, Options{
		BuildEpoch:              123456789,
		IPVersion:               4,
		IncludeReservedNetworks: true,
	})
	require.NoError(t, err)

	_, got := loaded.Get(netip.MustParseAddr("1.2.3.4"))
	assert.Equal(t, value, got)

	var rewritten bytes.Buffer
	_, writeErr = loaded.WriteTo(&rewritten)
	require.NoError(t, writeErr)
	assert.Equal(t, buf.Bytes(), rewritten.Bytes())
}

// TestStoreDecoderReleasesOverwrittenResult pins that a repeated Decode
// without takeResult does not leak the first result's reference.
func TestStoreDecoderReleasesOverwrittenResult(t *testing.T) {
	store := newValueStore()
	decoder := newStoreDecoder(store)

	// A map with one string entry: {"k": "a"}.
	first := []byte{0xe1, 0x41, 'k', 0x41, 'a'}
	_, err := mmdbdata.NewDecoder(first, 0).Cursor().UnmarshalCursor(decoder)
	require.NoError(t, err)
	// Pad the second buffer so its value has a distinct offset. The offset
	// cache would otherwise answer it with the first result.
	second := []byte{0x00, 0xe1, 0x41, 'k', 0x41, 'b'}
	_, err = mmdbdata.NewDecoder(second, 1).Cursor().UnmarshalCursor(decoder)
	require.NoError(t, err)

	store.release(decoder.takeResult())
	decoder.close()
	assert.Zero(t, liveValueNodeCount(store),
		"an overwritten result leaked its reference")
}

// TestStoreDecoderRejectsDuplicateMapKeys pins that a malformed map with a
// repeated key fails instead of interning an ambiguous container.
func TestStoreDecoderRejectsDuplicateMapKeys(t *testing.T) {
	store := newValueStore()
	decoder := newStoreDecoder(store)

	// A map with two entries that share the key "k".
	data := []byte{0xe2, 0x41, 'k', 0x41, 'a', 0x41, 'k', 0x41, 'b'}
	_, err := mmdbdata.NewDecoder(data, 0).Cursor().UnmarshalCursor(decoder)
	require.ErrorContains(t, err, `map has duplicate key "k"`)

	decoder.close()
	assert.Zero(t, liveValueNodeCount(store),
		"a rejected map leaked its children")
	require.NoError(t, store.audit(nil))
}

func TestStoreDecoderOwnsMapKeys(t *testing.T) {
	// The source keys are unsorted, and one is a prefix of another.
	data := []byte{
		0xe3,
		0x41, 'b', 0x41, '1',
		0x42, 'a', 'a', 0x41, '2',
		0x41, 'a', 0x41, '3',
	}
	expected := mmdbtype.Map{
		"a":  mmdbtype.String("3"),
		"aa": mmdbtype.String("2"),
		"b":  mmdbtype.String("1"),
	}
	store := newValueStore()
	decoder := newStoreDecoder(store)
	_, err := mmdbdata.NewDecoder(data, 0).Cursor().UnmarshalCursor(decoder)
	require.NoError(t, err)
	ref := decoder.takeResult()
	decoder.close()
	clear(data)
	assert.Equal(t, expected, store.materialize(ref))
	other, err := store.internUncached(expected)
	require.NoError(t, err)
	assert.Equal(t, other, ref, "loaded and inserted maps must share the same key order")
	store.release(ref)
	store.release(other)
	assert.Zero(t, liveValueNodeCount(store))
}

// TestStoreDecoderCachesPointerRecords decodes a search-tree record that
// points at a pointer, as the Perl writer can write. The record must share
// the target's reference, and its own offset must be cached.
func TestStoreDecoderCachesPointerRecords(t *testing.T) {
	const (
		targetOffset  = 0
		pointerOffset = 13
	)
	// A 12-byte string at offset 0, then a pointer to offset 0.
	data := append([]byte{0x4c}, "shared value"...)
	data = append(data, 0x20, 0x00)
	require.Len(t, data, pointerOffset+2)

	decodeRecord := func(t *testing.T, decoder *storeDecoder, offset uint) valueRef {
		t.Helper()
		require.NotContains(t, decoder.cache, offset)
		record := &recordDecoder{decoder: decoder, offset: offset}
		_, err := mmdbdata.NewDecoder(data, offset).Cursor().UnmarshalCursor(record)
		require.NoError(t, err)
		return decoder.takeResult()
	}
	requireCached := func(t *testing.T, decoder *storeDecoder, offset uint, want valueRef) {
		t.Helper()
		require.Equal(t, want, decoder.cache[offset], "offset %d", offset)
	}

	for name, firstOffset := range map[string]uint{
		"target first":  targetOffset,
		"pointer first": pointerOffset,
	} {
		t.Run(name, func(t *testing.T) {
			store := newValueStore()
			decoder := newStoreDecoder(store)

			first := decodeRecord(t, decoder, firstOffset)
			requireCached(t, decoder, firstOffset, first)
			if firstOffset == targetOffset {
				second := decodeRecord(t, decoder, pointerOffset)
				require.Equal(t, first, second)
				store.release(second)
			}
			// Either order leaves both offsets cached with one reference.
			requireCached(t, decoder, targetOffset, first)
			requireCached(t, decoder, pointerOffset, first)
			assert.Equal(t, mmdbtype.String("shared value"), store.materialize(first))

			store.release(first)
			decoder.close()
			assert.Zero(t, liveValueNodeCount(store))
			require.NoError(t, store.audit(nil))
		})
	}
}

// TestStoreDecoderReleasesChildrenOnContainerErrors pins that the container
// error paths release every partial child, so a truncated or corrupt source
// database yields an error instead of a refcount panic on hostile input.
func TestStoreDecoderReleasesChildrenOnContainerErrors(t *testing.T) {
	tests := []struct {
		name string
		data []byte
		want []string
	}{
		{
			name: "oversized uint16 encoding",
			data: []byte{0xa3, 0x01, 0x00, 0x00},
			want: []string{"uint16 size of 3"},
		},
		{
			name: "oversized uint32 encoding",
			data: []byte{0xc5, 0x01, 0x00, 0x00, 0x00, 0x00},
			want: []string{"uint32 size of 5"},
		},
		{
			name: "truncated map value",
			data: []byte{0xe1, 0x41, 'k', 0x4a},
			want: []string{`decoding value for map key "k"`, "decoding String at offset 3"},
		},
		{
			name: "invalid map key after valid entry",
			data: []byte{
				0xe2,
				0x41, 'k', 0x41, 'a',
				0x00, 0x07, 0x41, 'b',
			},
			want: []string{"reading map entry", "unexpected map key type: Bool"},
		},
		{
			name: "truncated slice element",
			data: []byte{0x02, 0x04, 0x41, 'a', 0x4a},
			want: []string{"decoding slice index 1", "decoding String at offset 4"},
		},
		{
			name: "unsupported nested type",
			data: []byte{0xe1, 0x41, 'k', 0x00, 0x09},
			want: []string{
				`decoding value for map key "k"`,
				"unsupported data type Unknown(16) at offset 3",
			},
		},
		{
			name: "truncated nested map",
			data: []byte{0xe1, 0x41, 'k', 0xe1, 0x41, 'n', 0x4a},
			want: []string{
				`decoding value for map key "k"`,
				"decoding Map at offset 3",
				`decoding value for map key "n"`,
				"decoding String at offset 6",
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := newValueStore()
			decoder := newStoreDecoder(store)
			_, err := mmdbdata.NewDecoder(test.data, 0).Cursor().UnmarshalCursor(decoder)
			require.Error(t, err)
			for _, want := range test.want {
				require.ErrorContains(t, err, want)
			}
			decoder.close()
			assert.Zero(t, liveValueNodeCount(store),
				"the failed decode leaked references")
			require.NoError(t, store.audit(nil))
		})
	}
}

// TestInsertRejectsUnsupportedValues pins the documented Tree-level contract:
// direct inserts validate the value and a failed insert leaves no live nodes
// behind.
func TestInsertRejectsUnsupportedValues(t *testing.T) {
	tests := []struct {
		name  string
		value mmdbtype.DataType
		want  string
	}{
		{
			name:  "raw pointer",
			value: mmdbtype.Pointer(7),
			want:  "unsupported MMDB data type mmdbtype.Pointer",
		},
		{
			name:  "nested pointer",
			value: mmdbtype.Map{"p": mmdbtype.Pointer(7)},
			want:  `interning value for map key "p"`,
		},
		{
			name:  "nil Uint128",
			value: (*mmdbtype.Uint128)(nil),
			want:  "cannot intern a nil *mmdbtype.Uint128",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tree := newTestTree(t, "mmdbwriter-insert-rejects")
			err := tree.Insert(netip.MustParsePrefix("1.2.3.0/24"), test.value)
			require.ErrorContains(t, err, test.want)
			assert.Zero(t, liveValueNodeCount(tree.valueStore),
				"the rejected insert left live nodes behind")
		})
	}
}

// TestInserterResultWithPointerIsRejected pins that validation covers an
// inserter's result, not only direct inserts.
func TestInserterResultWithPointerIsRejected(t *testing.T) {
	tree := newTestTree(t, "mmdbwriter-inserter-pointer")
	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("1.2.3.0/24"), mmdbtype.String("old"),
	))
	err := tree.InsertFunc(
		netip.MustParsePrefix("1.2.3.0/24"),
		mmdbtype.String("new"),
		func(_, _ mmdbtype.DataType, _ inserter.Metadata) (mmdbtype.DataType, error) {
			return mmdbtype.Map{"p": mmdbtype.Pointer(7)}, nil
		},
	)
	require.ErrorContains(t, err, "unsupported MMDB data type mmdbtype.Pointer")
}

// Reinserting store-owned views must reuse their references without hashing
// their contents, while keeping reference counts balanced.
func TestReinsertingGetViewsUsesIdentityCache(t *testing.T) {
	tree, err := New(Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
		RefcountAudit:           true,
	})
	require.NoError(t, err)
	require.NoError(t, tree.Insert(netip.MustParsePrefix("1.2.3.0/24"), mmdbtype.Map{
		"names": mmdbtype.Map{"en": mmdbtype.String("shared")},
	}))

	_, topLevel := tree.Get(netip.MustParseAddr("1.2.3.4"))
	hashCalls := 0
	hash := tree.valueStore.hashFunc
	tree.valueStore.hashFunc = func(data []byte) uint64 {
		hashCalls++
		return hash(data)
	}
	require.NoError(t, tree.Insert(netip.MustParsePrefix("2.2.2.0/24"), topLevel),
		"re-inserting a top-level Get view failed")
	assert.Zero(t, hashCalls, "a top-level Get view should bypass hashing")

	hashCalls = 0
	nested := topLevel.(mmdbtype.Map)["names"]
	require.NoError(t, tree.Insert(netip.MustParsePrefix("3.3.3.0/24"), nested),
		"re-inserting a nested Get view failed")
	assert.Zero(t, hashCalls, "a nested Get view should bypass hashing")

	_, got := tree.Get(netip.MustParseAddr("3.3.3.4"))
	assert.Equal(t, mmdbtype.Map{"en": mmdbtype.String("shared")}, got)
}

func TestUint128TreeRoundTrip(t *testing.T) {
	tree, err := New(Options{IPVersion: 4, IncludeReservedNetworks: true, BuildEpoch: 1})
	require.NoError(t, err)
	values := []mmdbtype.Uint128{
		{},
		{Low: math.MaxUint64},
		{High: 1},
		{High: 0x0102030405060708, Low: 0x090a0b0c0d0e0f10},
		{High: math.MaxUint64, Low: math.MaxUint64},
	}
	for i, value := range values {
		prefix := netip.PrefixFrom(netip.AddrFrom4([4]byte{1, 2, 3, byte(i)}), 32)
		require.NoError(t, tree.Insert(prefix, mmdbtype.Map{"value": &value}))
	}
	var original bytes.Buffer
	_, err = tree.WriteTo(&original)
	require.NoError(t, err)
	loaded, err := Load(
		writeTempFile(t, original.Bytes()),
		Options{IncludeReservedNetworks: true, BuildEpoch: 1},
	)
	require.NoError(t, err)
	for i, expected := range values {
		addr := netip.AddrFrom4([4]byte{1, 2, 3, byte(i)})
		_, value := loaded.Get(addr)
		assert.Equal(t, mmdbtype.Map{"value": expected}, value)
	}
	var rewritten bytes.Buffer
	_, err = loaded.WriteTo(&rewritten)
	require.NoError(t, err)
	assert.Equal(t, original.Bytes(), rewritten.Bytes())
}

// TestEmptyContainersRoundTrip pins empty values through serialization and
// load, the one case where node kind is the only discriminator between
// identical empty payloads.
func TestEmptyContainersRoundTrip(t *testing.T) {
	tree := newTestTree(t, "mmdbwriter-empty-containers")
	value := mmdbtype.Map{
		"emptyBytes": mmdbtype.Bytes{},
		"emptyMap":   mmdbtype.Map{},
		"emptySlice": mmdbtype.Slice{},
		"emptyStr":   mmdbtype.String(""),
	}
	require.NoError(t, tree.Insert(netip.MustParsePrefix("1.2.3.0/24"), value))

	path := writeTempDB(t, tree)

	loaded, err := Load(path, Options{IncludeReservedNetworks: true})
	require.NoError(t, err)
	_, got := loaded.Get(netip.MustParseAddr("1.2.3.4"))
	assert.Equal(t, value, got)
}

// TestLoadSharesRefsForSharedOffsets pins the decoder's offset cache: source
// networks that point at the same data record must intern to one shared
// reference rather than decoding the record once per network.
func TestLoadSharesRefsForSharedOffsets(t *testing.T) {
	tree, err := New(Options{
		DatabaseType:            "mmdbwriter-load-shared-offset",
		Description:             map[string]string{"en": "Test database"},
		IncludeReservedNetworks: true,
		IPVersion:               4,
		RecordSize:              24,
	})
	require.NoError(t, err)

	value := mmdbtype.Map{"shared": mmdbtype.String("value")}
	require.NoError(t, tree.Insert(netip.MustParsePrefix("1.1.1.0/24"), value))
	require.NoError(t, tree.Insert(netip.MustParsePrefix("2.2.2.0/24"), value))

	var buf bytes.Buffer
	_, writeErr := tree.WriteTo(&buf)
	require.NoError(t, writeErr)

	path := writeTempFile(t, buf.Bytes())

	loaded, err := Load(path, Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
	})
	require.NoError(t, err)

	_, first := loaded.getNode(loaded.root, [16]byte{1, 1, 1}, 0)
	_, second := loaded.getNode(loaded.root, [16]byte{2, 2, 2}, 0)
	require.Equal(t, recordTypeData, first.recordType)
	require.Equal(t, recordTypeData, second.recordType)
	assert.Equal(t, first.value, second.value, "shared offsets should share one reference")
	assert.EqualValues(t, 2, loaded.valueStore.node(first.value).refCount,
		"only the two records should reference the shared value after loading")
	assert.Equal(t, value, loaded.valueStore.materialize(first.value))
}

// TestLoadReusesNestedOffsetForRecord covers a record that the Go writer
// points at the first nested copy of its value. The first record caches that
// offset as a nested value, so the second record must hit the cache.
func TestLoadReusesNestedOffsetForRecord(t *testing.T) {
	tree := newTestTree(t, "mmdbwriter-load-nested-offset")

	shared := mmdbtype.Map{"k": mmdbtype.String("shared value")}
	outer := mmdbtype.Map{"nested": shared}
	require.NoError(t, tree.Insert(netip.MustParsePrefix("1.1.1.0/24"), outer))
	require.NoError(t, tree.Insert(netip.MustParsePrefix("2.2.2.0/24"), shared))

	data := writeTreeBytes(t, tree)

	reader, err := maxminddb.OpenBytes(data)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	store := newValueStore()
	decoder := newStoreDecoder(store)
	var refs []valueRef
	for res := range reader.Networks() {
		require.NoError(t, res.Err())
		_, cached := decoder.cache[uint(res.Offset())]
		if len(refs) == 0 {
			require.False(t, cached, "the first record must decode")
		} else {
			require.True(t, cached, "the second record must reuse the nested offset")
		}
		ref, err := decoder.decodeTopLevel(res)
		require.NoError(t, err)
		refs = append(refs, ref)
	}
	require.Len(t, refs, 2)
	require.Equal(t, refs[1], store.childRefs(store.node(refs[0]))[1])
	for _, ref := range refs {
		store.release(ref)
	}
	decoder.close()
	require.Zero(t, liveValueNodeCount(store))
	require.NoError(t, store.audit(nil))

	loaded, err := Load(writeTempFile(t, data), Options{
		IPVersion:               4,
		IncludeReservedNetworks: true,
	})
	require.NoError(t, err)
	_, first := loaded.getNode(loaded.root, [16]byte{1, 1, 1}, 0)
	_, second := loaded.getNode(loaded.root, [16]byte{2, 2, 2}, 0)
	require.Equal(t, recordTypeData, first.recordType)
	require.Equal(t, recordTypeData, second.recordType)
	assert.Equal(t, outer, loaded.valueStore.materialize(first.value))
	assert.Equal(t, shared, loaded.valueStore.materialize(second.value))
	nested := loaded.valueStore.childRefs(loaded.valueStore.node(first.value))[1]
	assert.Equal(t, second.value, nested)
	require.NoError(t, loaded.auditValueStore())
}

func TestTreeInsertAndGet(t *testing.T) {
	bigInt := big.Int{}
	bigInt.SetString("1329227995784915872903807060280344576", 10)
	uint128, err := mmdbtype.Uint128FromBig(&bigInt)
	require.NoError(t, err)
	var allTypesGetSubmap mmdbtype.DataType = mmdbtype.Map{
		"mapX": mmdbtype.Map{
			"arrayX": mmdbtype.Slice{
				mmdbtype.Uint64(0x7),
				mmdbtype.Uint64(0x8),
				mmdbtype.Uint64(0x9),
			},
			"utf8_stringX": mmdbtype.String("hello"),
		},
	}
	var allTypesGetRecord mmdbtype.DataType = mmdbtype.Map{
		"array": mmdbtype.Slice{
			mmdbtype.Uint64(1),
			mmdbtype.Uint64(2),
			mmdbtype.Uint64(3),
		},
		"boolean": mmdbtype.Bool(true),
		"bytes": mmdbtype.Bytes{
			0x0,
			0x0,
			0x0,
			0x2a,
		},
		"double":      mmdbtype.Float64(42.123456),
		"float":       mmdbtype.Float32(1.1),
		"int32":       mmdbtype.Int32(-268435456),
		"map":         allTypesGetSubmap,
		"uint128":     uint128,
		"uint16":      mmdbtype.Uint64(0x64),
		"uint32":      mmdbtype.Uint64(0x10000000),
		"uint64":      mmdbtype.Uint64(0x1000000000000000),
		"utf8_string": mmdbtype.String("unicode! ☯ - ♫"),
	}

	var allTypesLookupSubmap any = map[string]any{
		"mapX": map[string]any{
			"arrayX": []any{
				uint64(0x7),
				uint64(0x8),
				uint64(0x9),
			},
			"utf8_stringX": "hello",
		},
	}
	var allTypesLookupRecord any = map[string]any{
		"array": []any{
			uint64(1),
			uint64(2),
			uint64(3),
		},
		"boolean": true,
		"bytes": []uint8{
			0x0,
			0x0,
			0x0,
			0x2a,
		},
		"double":      42.123456,
		"float":       float32(1.1),
		"int32":       int32(-268435456),
		"map":         allTypesLookupSubmap,
		"uint128":     &bigInt,
		"uint16":      uint64(0x64),
		"uint32":      uint64(0x10000000),
		"uint64":      uint64(0x1000000000000000),
		"utf8_string": "unicode! ☯ - ♫",
	}

	stringsGetRecord := mmdbtype.Map{
		// firstSize
		"size28": mmdbtype.String(strings.Repeat("*", 28)),
		"size29": mmdbtype.String(strings.Repeat("*", 29)),
		"size30": mmdbtype.String(strings.Repeat("*", 30)),
		// secondSize
		"size284": mmdbtype.String(strings.Repeat("*", 284)),
		"size285": mmdbtype.String(strings.Repeat("*", 285)),
		"size286": mmdbtype.String(strings.Repeat("*", 286)),
		// thirdSize
		"size65820": mmdbtype.String(strings.Repeat("*", 65820)),
		"size65821": mmdbtype.String(strings.Repeat("*", 65821)),
		"size65822": mmdbtype.String(strings.Repeat("*", 65822)),
		// maxSize
		"maxSizeMinus1": mmdbtype.String(strings.Repeat("*", 16843036)),
	}

	tests := []struct {
		name                    string
		disableIPv4Aliasing     bool
		includeReservedNetworks bool
		insertType              string // "net" or "range or "" for both.
		inserts                 []testInsert
		insertErrors            []testInsertError
		gets                    []testGet
		expectedNodeCount       int
	}{
		{
			name:                    "::/0 insert",
			disableIPv4Aliasing:     true,
			includeReservedNetworks: true,
			inserts: []testInsert{
				{
					network: "::/0",
					start:   "::",
					end:     "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
					value:   mmdbtype.String("string"),
				},
			},
			gets: []testGet{
				{
					ip:                  "8.1.1.0",
					expectedNetwork:     "::/1",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
				{
					ip:                  "8000::",
					expectedNetwork:     "8000::/1",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
			},
			expectedNodeCount: 1,
		},
		{
			name:                    "::/1 insert, IPv4 lookup",
			includeReservedNetworks: true,
			inserts: []testInsert{
				{
					network: "::/1",
					start:   "::",
					end:     "7fff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
					value:   mmdbtype.String("string"),
				},
			},
			gets: []testGet{
				{
					ip:                  "1.1.1.1",
					expectedNetwork:     "0.0.0.0/1",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
			},
			expectedNodeCount: 142,
		},
		{
			name:                    "8000::/1 insert",
			includeReservedNetworks: true,
			inserts: []testInsert{
				{
					network: "8000::/1",
					start:   "8000::",
					end:     "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
					value:   mmdbtype.String("string"),
				},
			},
			gets: []testGet{
				{
					ip:                  "8000::",
					expectedNetwork:     "8000::/1",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
			},
			expectedNodeCount: 142,
		},
		{
			name:                    "overwriting smaller network with bigger network",
			includeReservedNetworks: true,
			inserts: []testInsert{
				{
					network: "2003:1000::/32",
					start:   "2003:1000::",
					end:     "2003:1000:ffff:ffff:ffff:ffff:ffff:ffff",
					value:   mmdbtype.String("string"),
				},
				{
					network: "2003::/16",
					start:   "2003::",
					end:     "2003:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
					value:   mmdbtype.String("new string"),
				},
			},
			gets: []testGet{
				{
					ip:                  "2003::",
					expectedNetwork:     "2003::/16",
					expectedGetValue:    mmdbtype.String("new string"),
					expectedLookupValue: s2ip("new string"),
				},
				{
					ip:                  "2003:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
					expectedNetwork:     "2003::/16",
					expectedGetValue:    mmdbtype.String("new string"),
					expectedLookupValue: s2ip("new string"),
				},
			},
			expectedNodeCount: 142,
		},
		{
			name:                    "insert smaller network into bigger network",
			includeReservedNetworks: true,
			inserts: []testInsert{
				{
					network: "2003::/16",
					start:   "2003::",
					end:     "2003:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
					value:   mmdbtype.String("string"),
				},
				{
					network: "2003:1000::/32",
					start:   "2003:1000::",
					end:     "2003:1000:ffff:ffff:ffff:ffff:ffff:ffff",
					value:   mmdbtype.String("new string"),
				},
			},
			gets: []testGet{
				{
					ip:                  "2003::",
					expectedNetwork:     "2003::/20",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
				{
					ip:                  "2003:1000::",
					expectedNetwork:     "2003:1000::/32",
					expectedGetValue:    mmdbtype.String("new string"),
					expectedLookupValue: s2ip("new string"),
				},
				{
					ip:                  "2003:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
					expectedNetwork:     "2003:8000::/17",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
			},
			expectedNodeCount: 158,
		},
		{
			name:                    "inserting IPv4 address in IPv6 tree, without aliasing",
			disableIPv4Aliasing:     true,
			includeReservedNetworks: true,
			inserts: []testInsert{
				{
					network: "1.1.1.1/32",
					start:   "1.1.1.1",
					end:     "1.1.1.1",
					value:   mmdbtype.String("string"),
				},
			},
			gets: []testGet{
				{
					ip:                  "1.1.1.1",
					expectedNetwork:     "1.1.1.1/32",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
				{
					ip:                  "::1.1.1.1",
					expectedNetwork:     "::101:101/128",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
				{
					// The IPv4 network should not be aliased
					ip:              "2002:100:100::",
					expectedNetwork: "2000::/3",
				},
			},
			expectedNodeCount: 128,
		},
		{
			name: "reserved and aliased networks",
			inserts: []testInsert{
				{
					network: "::/1",
					start:   "::",
					end:     "7fff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
					value:   mmdbtype.String("string"),
				},
			},
			insertErrors: []testInsertError{
				{
					network:          "10.0.0.0/8",
					start:            "10.0.0.0",
					end:              "10.255.255.255",
					expectedErrorMsg: "attempt to insert 10.0.0.0/8 into 10.0.0.0/8, which is a reserved network",
				},
				{
					network:          "10.0.0.1/32",
					start:            "10.0.0.1",
					end:              "10.0.0.1",
					expectedErrorMsg: "attempt to insert 10.0.0.1/32 into 10.0.0.0/8, which is a reserved network",
				},
				{
					network:          "2002:100::/24",
					start:            "2002:100::",
					end:              "2002:1ff:ffff:ffff:ffff:ffff:ffff:ffff",
					expectedErrorMsg: "attempt to insert 2002:100::/24 into 2002::/16, which is an aliased network",
				},
			},
			gets: []testGet{
				{
					ip:                  "1.1.1.1",
					expectedNetwork:     "1.0.0.0/8",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
				{
					// This is within a reserved network
					ip:              "203.0.113.0",
					expectedNetwork: "203.0.113.0/24",
				},
				{
					// This is in an aliased network
					ip:                  "2002:100:100::",
					expectedNetwork:     "2002:100::/24",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
			},
			expectedNodeCount: 351,
		},
		{
			name: "all types and pointers",
			inserts: []testInsert{
				{
					network: "1.1.1.0/24",
					start:   "1.1.1.0",
					end:     "1.1.1.255",
					value:   allTypesGetSubmap,
				},
				{
					network: "1.1.2.0/24",
					start:   "1.1.2.0",
					end:     "1.1.2.255",
					value:   allTypesGetRecord,
				},
			},
			gets: []testGet{
				{
					ip:                  "1.1.1.0",
					expectedNetwork:     "1.1.1.0/24",
					expectedGetValue:    allTypesGetSubmap,
					expectedLookupValue: &allTypesLookupSubmap,
				},
				{
					ip:                  "1.1.2.128",
					expectedNetwork:     "1.1.2.0/24",
					expectedGetValue:    allTypesGetRecord,
					expectedLookupValue: &allTypesLookupRecord,
				},
			},
			expectedNodeCount: 368,
		},
		{
			name: "node pruning - adjacent",
			inserts: []testInsert{
				{
					network: "1.1.0.0/24",
					start:   "1.1.0.0",
					end:     "1.1.0.255",
					value: mmdbtype.Map{
						"a": mmdbtype.Slice{mmdbtype.Uint64(1), mmdbtype.Bytes{1, 2}},
					},
				},
				{
					network: "1.1.1.0/24",
					start:   "1.1.1.0",
					end:     "1.1.1.255",
					// We intentionally don't use the same variable for
					// here and above as we want them to be different instances.
					value: mmdbtype.Map{
						"a": mmdbtype.Slice{mmdbtype.Uint64(1), mmdbtype.Bytes{1, 2}},
					},
				},
			},
			gets: []testGet{
				{
					ip:              "1.1.0.0",
					expectedNetwork: "1.1.0.0/23",
					expectedGetValue: mmdbtype.Map{
						"a": mmdbtype.Slice{mmdbtype.Uint64(1), mmdbtype.Bytes{1, 2}},
					},
					expectedLookupValue: func() *any {
						v := any(map[string]any{"a": []any{uint64(1), []byte{1, 2}}})
						return &v
					}(),
				},
			},
			expectedNodeCount: 366,
		},
		{
			name: "node pruning - inserting smaller duplicate into larger",
			inserts: []testInsert{
				{
					network: "1.1.0.0/24",
					start:   "1.1.0.0",
					end:     "1.1.0.255",
					value: mmdbtype.Map{
						"a": mmdbtype.Slice{mmdbtype.Uint64(1), mmdbtype.Bytes{1, 2}},
					},
				},
				{
					network: "1.1.0.128/26",
					start:   "1.1.0.128",
					end:     "1.1.0.191",
					// We intentionally don't use the same variable for
					// here and above as we want them to be different instances.
					value: mmdbtype.Map{
						"a": mmdbtype.Slice{mmdbtype.Uint64(1), mmdbtype.Bytes{1, 2}},
					},
				},
			},
			gets: []testGet{
				{
					ip:              "1.1.0.0",
					expectedNetwork: "1.1.0.0/24",
					expectedGetValue: mmdbtype.Map{
						"a": mmdbtype.Slice{mmdbtype.Uint64(1), mmdbtype.Bytes{1, 2}},
					},
					expectedLookupValue: func() *any {
						v := any(map[string]any{"a": []any{uint64(1), []byte{1, 2}}})
						return &v
					}(),
				},
			},
			expectedNodeCount: 367,
		},
		{
			name: "node pruning - inserting smaller non-duplicate and then duplicate into larger",
			inserts: []testInsert{
				{
					network: "1.1.0.0/24",
					start:   "1.1.0.0",
					end:     "1.1.0.255",
					value: mmdbtype.Map{
						"a": mmdbtype.Slice{mmdbtype.Uint64(1), mmdbtype.Bytes{1, 2}},
					},
				},
				{
					network: "1.1.0.128/26",
					start:   "1.1.0.128",
					end:     "1.1.0.191",
					// We intentionally don't use the same variable for
					// here and above as we want them to be different instances.
					value: mmdbtype.Map{"a": mmdbtype.Int32(1)},
				},
				{
					network: "1.1.0.128/26",
					start:   "1.1.0.128",
					end:     "1.1.0.191",
					// We intentionally don't use the same variable for
					// here and above as we want them to be different instances.
					value: mmdbtype.Map{
						"a": mmdbtype.Slice{mmdbtype.Uint64(1), mmdbtype.Bytes{1, 2}},
					},
				},
			},
			gets: []testGet{
				{
					ip:              "1.1.0.0",
					expectedNetwork: "1.1.0.0/24",
					expectedGetValue: mmdbtype.Map{
						"a": mmdbtype.Slice{mmdbtype.Uint64(1), mmdbtype.Bytes{1, 2}},
					},
					expectedLookupValue: func() *any {
						v := any(map[string]any{"a": []any{uint64(1), []byte{1, 2}}})
						return &v
					}(),
				},
			},
			expectedNodeCount: 367,
		},
		{
			name:       "insertion of range with multiple subnets",
			insertType: "range",
			inserts: []testInsert{
				{
					start: "1.1.1.0",
					end:   "1.1.1.6",
					value: mmdbtype.String("string"),
				},
			},
			gets: []testGet{
				{
					ip:                  "1.1.1.0",
					expectedNetwork:     "1.1.1.0/30",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
				{
					ip:                  "1.1.1.1",
					expectedNetwork:     "1.1.1.0/30",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
				{
					ip:                  "1.1.1.2",
					expectedNetwork:     "1.1.1.0/30",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
				{
					ip:                  "1.1.1.3",
					expectedNetwork:     "1.1.1.0/30",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
				{
					ip:                  "1.1.1.4",
					expectedNetwork:     "1.1.1.4/31",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
				{
					ip:                  "1.1.1.5",
					expectedNetwork:     "1.1.1.4/31",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
				{
					ip:                  "1.1.1.6",
					expectedNetwork:     "1.1.1.6/32",
					expectedGetValue:    mmdbtype.String("string"),
					expectedLookupValue: s2ip("string"),
				},
			},
			expectedNodeCount: 375,
		},
		{
			name: "insertion of strings at boundary control byte size",
			inserts: []testInsert{
				{
					network: "1.1.1.1/32",
					start:   "1.1.1.1",
					end:     "1.1.1.1",
					value:   stringsGetRecord,
				},
			},
			gets: []testGet{
				{
					ip:                        "1.1.1.1",
					expectedNetwork:           "1.1.1.1/32",
					expectedGetValue:          stringsGetRecord,
					exceedsReaderDecodeBudget: true,
				},
			},
			expectedNodeCount: 375,
		},
	}

	for _, recordSize := range []int{24, 28, 32} {
		t.Run(fmt.Sprintf("Record Size: %d", recordSize), func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					epochSec := time.Now().Unix()
					tree, err := New(
						Options{
							BuildEpoch:              epochSec,
							DatabaseType:            "mmdbwriter-test",
							Description:             map[string]string{"en": "Test database"},
							DisableIPv4Aliasing:     test.disableIPv4Aliasing,
							IncludeReservedNetworks: test.includeReservedNetworks,
							RecordSize:              recordSize,
						},
					)
					require.NoError(t, err)
					switch test.insertType {
					case "", "net":
						for _, insert := range test.inserts {
							network, err := netip.ParsePrefix(insert.network)
							require.NoError(t, err)

							require.NoError(t, tree.Insert(network, insert.value))
						}
						for _, insert := range test.insertErrors {
							network, err := netip.ParsePrefix(insert.network)
							require.NoError(t, err)

							err = tree.Insert(network, insert.value)

							require.EqualError(t, err, insert.expectedErrorMsg)
						}
					case "range":
						for _, insert := range test.inserts {
							start, err := netip.ParseAddr(insert.start)
							require.NoError(t, err)
							end, err := netip.ParseAddr(insert.end)
							require.NoError(t, err)

							require.NoError(t, tree.InsertRange(start, end, insert.value))
						}
						for _, insert := range test.insertErrors {
							start, err := netip.ParseAddr(insert.start)
							require.NoError(t, err)
							end, err := netip.ParseAddr(insert.end)
							require.NoError(t, err)

							err = tree.InsertRange(start, end, insert.value)
							require.EqualError(t, err, insert.expectedErrorMsg)
						}
					}

					tree.finalize()

					for _, get := range test.gets {
						network, value := tree.Get(netip.MustParseAddr(get.ip))

						assert.Equal(
							t,
							get.expectedNetwork,
							network.String(),
							"network for %s",
							get.ip,
						)
						assert.Equal(t, get.expectedGetValue, value, "value for %s", get.ip)
					}

					distinct, total := referenceSubtreeCount(tree)
					assert.Equal(t, test.expectedNodeCount, total)
					assert.Equal(t, distinct, tree.nodeCount)

					buf := &bytes.Buffer{}
					numBytes, err := tree.WriteTo(buf)
					require.NoError(t, err)

					checkMMDB(t, buf, test.gets, "MMDB lookups on New tree")

					assert.Equal(t, int64(buf.Len()), numBytes, "number of bytes")

					bufBytes := buf.Bytes()
					path := writeTempFile(t, bufBytes)

					loadBuf := &bytes.Buffer{}
					tree, err = Load(path,
						Options{
							BuildEpoch:              epochSec,
							DisableIPv4Aliasing:     test.disableIPv4Aliasing,
							IncludeReservedNetworks: test.includeReservedNetworks,
							RecordSize:              recordSize,
						},
					)
					require.NoError(t, err)

					_, err = tree.WriteTo(loadBuf)
					require.NoError(t, err)

					checkMMDB(t, loadBuf, test.gets, "MMDB lookups on Load tree")

					assert.Equal(
						t,
						bufBytes,
						loadBuf.Bytes(),
						"Load + WriteTo generates an identical database",
					)
				})
			}
		})
	}
}

func checkMMDB(t *testing.T, buf *bytes.Buffer, gets []testGet, name string) {
	t.Helper()

	t.Run(name, func(t *testing.T) {
		reader, err := maxminddb.OpenBytes(buf.Bytes())
		require.NoError(t, err)

		defer reader.Close()

		expectVerifyBudgetError := false
		for _, get := range gets {
			res := reader.Lookup(netip.MustParseAddr(get.ip))
			if get.exceedsReaderDecodeBudget {
				expectVerifyBudgetError = true
				decoder := mmdbtype.NewUnmarshaler()
				err := res.Decode(decoder)
				require.NoError(t, err)
				assert.True(t, get.expectedGetValue.Equal(decoder.Result()),
					"value for %s in database", get.ip)
			} else {
				var value any
				err := res.Decode(&value)
				require.NoError(t, err)
				if get.expectedLookupValue != nil {
					assert.Equal(t, *get.expectedLookupValue, value,
						"value for %s in database", get.ip)
				}
			}

			assert.Equal(
				t,
				get.expectedNetwork,
				res.Prefix().String(),
				"network for %s in database",
				get.ip,
			)

			if get.expectedLookupValue == nil && !get.exceedsReaderDecodeBudget {
				assert.False(t, res.Found(), "%s is not in the database", get.ip)
			} else {
				assert.True(t, res.Found(), "%s is in the database", get.ip)
			}
		}
		verifyErr := reader.Verify()
		if expectVerifyBudgetError {
			require.ErrorContains(t, verifyErr, "maximum decoded record size")
		} else {
			require.NoError(t, verifyErr, "verify database format")
		}
	})
}

// This test case exists to test a bug that we experienced where a value
// could reappear on a later insert after being removed from the record.
// This happened as we were only changing the record type and not
// removing the underlying data.
func TestInsertFunc_RemovalAndLaterInsert(t *testing.T) {
	tree, err := New(
		Options{},
	)
	require.NoError(t, err)

	network := netip.MustParsePrefix("::1.1.1.0/120")

	value := mmdbtype.String("value")
	require.NoError(t, tree.Insert(network, value))

	ip := netip.MustParseAddr("::1.1.1.1")

	recNetwork, recValue := tree.Get(ip)

	assert.Equal(t, network, recNetwork)
	assert.Equal(t, value, recValue)

	removedNetwork := netip.MustParsePrefix("::1.1.1.1/128")

	err = tree.InsertPureFunc(
		removedNetwork,
		nil,
		inserter.Remove,
	)
	require.NoError(t, err)

	recNetwork, recValue = tree.Get(ip)

	assert.Equal(t, removedNetwork, recNetwork)
	assert.Nil(t, recValue)

	err = tree.InsertFunc(
		removedNetwork,
		nil,
		inserter.Func(func(v, _ mmdbtype.DataType, _ inserter.Metadata) (mmdbtype.DataType, error) {
			return v, nil
		}),
	)
	require.NoError(t, err)

	recNetwork, recValue = tree.Get(ip)

	assert.Equal(t, removedNetwork, recNetwork)
	assert.Nil(t, recValue)
}

// See GitHub #62.
func TestGet_IPv4MappedIn128BitTree(t *testing.T) {
	writer, err := New(Options{DatabaseType: "GitHub #62"})
	require.NoError(t, err)

	network := netip.MustParsePrefix("1.0.0.0/24")

	err = writer.Insert(network, mmdbtype.Map{"country_code": mmdbtype.String("AU")})
	require.NoError(t, err)

	getNetwork, _ := writer.Get(netip.MustParseAddr("1.0.0.1"))

	assert.Equal(t, network.String(), getNetwork.String(), "IPv4 lookup")

	getNetwork, _ = writer.Get(netip.MustParseAddr("::ffff:1.0.0.1"))

	assert.Equal(t, network.String(), getNetwork.String(), "IPv4-mapped lookup")
}

func TestGetMatchesReaderWithoutIPv4Aliasing(t *testing.T) {
	addr := netip.MustParseAddr("::ffff:1.2.3.4")
	value := mmdbtype.String("value")
	for _, test := range []struct {
		name   string
		insert func(*Tree) error
		want   mmdbtype.DataType
	}{
		{
			name: "range over the IPv4-mapped addresses",
			insert: func(tree *Tree) error {
				return tree.InsertRange(
					netip.MustParseAddr("::fffe:0:1"),
					netip.MustParseAddr("::1:0:0:5"),
					value,
				)
			},
			want: value,
		},
		{
			name: "IPv4-mapped prefix",
			insert: func(tree *Tree) error {
				return tree.Insert(netip.MustParsePrefix("::ffff:0:0/96"), value)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			tree, err := New(Options{DisableIPv4Aliasing: true, IncludeReservedNetworks: true})
			require.NoError(t, err)
			require.NoError(t, test.insert(tree))

			reader, err := maxminddb.OpenBytes(writeTreeBytes(t, tree))
			require.NoError(t, err)
			result := reader.Lookup(addr)
			require.NoError(t, result.Err())
			require.Equal(t, test.want != nil, result.Found())

			network, got := tree.Get(addr)
			require.Equal(t, test.want, got)
			require.Equal(t, result.Prefix(), network)

			// IPv4 lookups do not depend on aliasing.
			_, got = tree.Get(netip.MustParseAddr("1.2.3.4"))
			require.NotEqual(t, test.want, got)
		})
	}
}

func TestGetThroughIPv4AliasInCompressedPath(t *testing.T) {
	tree, err := New(Options{DatabaseType: "mmdbwriter-alias-path"})
	require.NoError(t, err)

	// A lone /29 is stored as a compressed path until WriteTo expands it.
	require.NoError(t, tree.Insert(netip.MustParsePrefix("1.2.3.0/29"), mmdbtype.Uint32(1)))

	tests := []struct {
		addr    string
		network string
		value   mmdbtype.DataType
	}{
		{"1.2.3.4", "1.2.3.0/29", mmdbtype.Uint32(1)},
		{"2001:0:102:304::", "2001:0:102:300::/61", mmdbtype.Uint32(1)},
		{"2002:102:304::", "2002:102:300::/45", mmdbtype.Uint32(1)},
		// These diverge from the path at the /24 boundary.
		{"1.2.2.4", "1.2.2.0/24", nil},
		{"2001:0:102:204::", "2001:0:102:200::/56", nil},
		{"2002:102:204::", "2002:102:200::/40", nil},
	}

	check := func(t *testing.T) {
		t.Helper()
		for _, test := range tests {
			network, value := tree.Get(netip.MustParseAddr(test.addr))
			assert.Equal(t, test.network, network.String(), test.addr)
			assert.Equal(t, test.value, value, test.addr)
		}
	}

	t.Run("before WriteTo", check)
	_, err = tree.WriteTo(io.Discard)
	require.NoError(t, err)
	t.Run("after WriteTo", check)
}

// getRecord copies the 4 aliased IPv4 bytes from the 16-byte address.
func TestIPv4AliasNetworkLengths(t *testing.T) {
	for _, network := range ipv4AliasNetworks {
		prefix := netip.MustParsePrefix(network)
		assert.Zero(t, prefix.Bits()%8, network)
		assert.LessOrEqual(t, prefix.Bits(), 96, network)
	}
}

func s2ip(v string) *any {
	i := any(v)
	return &i
}

// TestInsertPureFuncEqualResultKeepsReference pins the reference accounting
// when a pure inserter returns a value equal to the existing one: interning
// the result resolves to the same canonical node and takes the one reference
// the memo owns, and releaseResolved releases exactly that reference.
func TestInsertPureFuncEqualResultKeepsReference(t *testing.T) {
	tree := newTestTree(t, "mmdbwriter-pure-equal")

	prefix := netip.MustParsePrefix("1.0.0.0/8")
	require.NoError(t, tree.Insert(prefix, mmdbtype.String("value")))

	require.NoError(t, tree.InsertPureFunc(
		prefix,
		mmdbtype.String("value"),
		func(existingValue, _ mmdbtype.DataType) (mmdbtype.DataType, error) {
			return existingValue, nil
		},
	))

	require.Equal(t, 1, liveValueNodeCount(tree.valueStore),
		"the retained value was unlinked while a record still referenced it")

	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("2.0.0.0/8"), mmdbtype.String("value"),
	))
	assert.Equal(t, 1, liveValueNodeCount(tree.valueStore),
		"an equal value failed to deduplicate")
}

// TestInsertFuncReleasesRedundantStoredReference covers the other uncovered
// ownership arm: an ordinary inserter whose result is not Equal to the existing
// value, but which deduplicates back onto that same value once stored. The
// reference the store took must be released.
func TestInsertFuncReleasesRedundantStoredReference(t *testing.T) {
	tree := newTestTree(t, "mmdbwriter-owned-release")

	prefix := netip.MustParsePrefix("1.0.0.0/8")
	require.NoError(t, tree.Insert(prefix, mmdbtype.String("shared")))

	_, storedRecord := tree.getNode(tree.root, [16]byte{1}, 0)
	require.Equal(t, recordTypeData, storedRecord.recordType)
	storedRef := storedRecord.value
	require.EqualValues(t, 1, tree.valueStore.node(storedRef).refCount)

	// A pointer form normalizes to the value form, so interning the result
	// deduplicates back onto the record's own value, leaving a reference that
	// must be released.
	shared := mmdbtype.String("shared")
	require.NoError(t, tree.InsertFunc(
		prefix,
		mmdbtype.String("ignored"),
		func(_, _ mmdbtype.DataType, _ inserter.Metadata) (mmdbtype.DataType, error) {
			return &shared, nil
		},
	))

	assert.Equal(t, 1, liveValueNodeCount(tree.valueStore))
	assert.EqualValues(t, 1, tree.valueStore.node(storedRef).refCount,
		"a redundant stored reference leaked")
}

// TestInsertPureFuncMatchesInsertFuncOutput is the differential that most
// directly encodes the contract of the pure insert methods: memoizing a pure
// function must not change the database.
func TestInsertPureFuncMatchesInsertFuncOutput(t *testing.T) {
	build := func(pure bool) []byte {
		tree, err := New(Options{
			DatabaseType:            "mmdbwriter-pure-differential",
			Description:             map[string]string{"en": "Test database"},
			IPVersion:               4,
			RecordSize:              24,
			IncludeReservedNetworks: true,
			BuildEpoch:              1,
		})
		require.NoError(t, err)

		for i := range 8 {
			require.NoError(t, tree.Insert(
				netip.MustParsePrefix(
					netip.AddrFrom4([4]byte{1, byte(i), 0, 0}).String()+"/16",
				),
				mmdbtype.Map{"n": mmdbtype.Uint32(uint32(i % 3))},
			))
		}

		prefix := netip.MustParsePrefix("1.0.0.0/8")
		value := mmdbtype.Map{"added": mmdbtype.String("x")}
		if pure {
			require.NoError(t, tree.InsertPureFunc(prefix, value, inserter.DeepMerge))
		} else {
			require.NoError(t, tree.InsertFunc(
				prefix,
				value,
				func(existingValue, newValue mmdbtype.DataType, _ inserter.Metadata) (
					mmdbtype.DataType,
					error,
				) {
					return inserter.DeepMerge(existingValue, newValue)
				},
			))
		}

		var buf bytes.Buffer
		_, writeErr := tree.WriteTo(&buf)
		require.NoError(t, writeErr)
		return buf.Bytes()
	}

	assert.Equal(t, build(false), build(true))
}

// TestInsertPureFuncNilResultRemovesRecords covers a memoized nil result, which
// is the common outcome for inserter.Remove.
func TestInsertPureFuncNilResultRemovesRecords(t *testing.T) {
	tree := newTestTree(t, "mmdbwriter-pure-nil")

	for i := range 4 {
		require.NoError(t, tree.Insert(
			netip.MustParsePrefix(
				netip.AddrFrom4([4]byte{1, byte(i), 0, 0}).String()+"/16",
			),
			mmdbtype.String("value"),
		))
	}

	require.NoError(t, tree.InsertPureFunc(
		netip.MustParsePrefix("1.0.0.0/8"),
		mmdbtype.String("ignored"),
		inserter.Remove,
	))

	assert.Zero(t, liveValueNodeCount(tree.valueStore), "removed values were not released")
}

// TestInsertPureFuncCreatesPathFromEmptySpace covers the compressed-path branch
// a pure inserter takes when nothing covers the network yet.
func TestInsertPureFuncCreatesPathFromEmptySpace(t *testing.T) {
	tree := newTestTree(t, "mmdbwriter-pure-empty")

	prefix := netip.MustParsePrefix("9.9.9.0/24")
	require.NoError(t, tree.InsertPureFunc(
		prefix, mmdbtype.String("value"), inserter.Replace,
	))

	gotPrefix, value := tree.Get(netip.MustParseAddr("9.9.9.1"))
	assert.Equal(t, prefix, gotPrefix)
	assert.Equal(t, mmdbtype.String("value"), value)

	var buf bytes.Buffer
	_, writeErr := tree.WriteTo(&buf)
	require.NoError(t, writeErr)
	assert.NotZero(t, buf.Len())
}

// writeMetadataPatchedDB writes a valid database with one metadata value
// replaced. Both ip_version and record_size are encoded as a uint16 with a
// one-byte payload, so the byte after the key and its control byte is the
// value.
func writeMetadataPatchedDB(t *testing.T, key string, value byte) string {
	t.Helper()

	tree := newTestTree(t, "mmdbwriter-metadata")
	require.NoError(t, tree.Insert(
		netip.MustParsePrefix("1.2.3.0/24"),
		mmdbtype.String("value"),
	))

	var buf bytes.Buffer
	_, writeErr := tree.WriteTo(&buf)
	require.NoError(t, writeErr)

	dbBytes := append([]byte(nil), buf.Bytes()...)
	i := bytes.LastIndex(dbBytes, []byte(key))
	require.GreaterOrEqual(t, i, 0)
	// A uint16 with a one-byte payload has control byte 0xa1. Verify it so a
	// metadata layout change fails here instead of patching the wrong byte.
	require.Equal(t, byte(0xa1), dbBytes[i+len(key)],
		"metadata value for %q is no longer a one-byte uint16", key)
	dbBytes[i+len(key)+1] = value

	return writeTempFile(t, dbBytes)
}

// TestLoadRejectsUnsupportedMetadataDimensions covers the metadata validation
// added for loaded databases.
func TestLoadRejectsUnsupportedMetadataDimensions(t *testing.T) {
	t.Run("unsupported ip version", func(t *testing.T) {
		path := writeMetadataPatchedDB(t, "ip_version", 5)

		_, err := Load(path, Options{IncludeReservedNetworks: true})

		require.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported IP version: 5")
		assert.Contains(t, err.Error(), path,
			"the error does not say which database failed")
	})

	t.Run("unsupported record size", func(t *testing.T) {
		path := writeMetadataPatchedDB(t, "record_size", 20)

		_, err := Load(path, Options{IncludeReservedNetworks: true})

		require.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported record size: 20")
		assert.Contains(t, err.Error(), path,
			"the error does not say which database failed")
	})

	t.Run("absent record size", func(t *testing.T) {
		path := writeMetadataPatchedDB(t, "record_size", 0)

		_, err := Load(path, Options{IncludeReservedNetworks: true})

		require.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported record size: 0")
		assert.Contains(t, err.Error(), path,
			"the error does not say which database failed")
	})

	t.Run("absent ip version", func(t *testing.T) {
		path := writeMetadataPatchedDB(t, "ip_version", 0)

		_, err := Load(path, Options{IncludeReservedNetworks: true})

		require.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported IP version: 0")
	})

	// The reader rejects the metadata when it opens the database, so explicit
	// options cannot replace an unsupported ip_version.
	t.Run("explicit options do not bypass the ip_version metadata", func(t *testing.T) {
		path := writeMetadataPatchedDB(t, "ip_version", 5)

		_, err := Load(path, Options{
			IPVersion:               4,
			RecordSize:              24,
			IncludeReservedNetworks: true,
		})

		require.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported IP version: 5")
	})

	// The reader reads the source tree with the source size, so an explicit
	// RecordSize cannot replace it.
	t.Run("explicit RecordSize does not bypass the source record_size", func(t *testing.T) {
		path := writeMetadataPatchedDB(t, "record_size", 20)

		_, err := Load(path, Options{
			RecordSize:              24,
			IncludeReservedNetworks: true,
		})

		require.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported record size: 20")
	})
}

// TestSignedZeroIsNeverSilentlyDropped pins that an inserted signed zero
// replaces an existing one of the opposite sign. The two encodings differ on
// the wire, so keeping the old value would silently discard the new sign. This
// must not depend on whether an unrelated sibling key also changed.
func TestSignedZeroIsNeverSilentlyDropped(t *testing.T) {
	negativeZero := mmdbtype.Float64(math.Copysign(0, -1))

	tests := []struct {
		name     string
		newValue mmdbtype.Map
	}{
		{
			name: "only the signed zero changes",
			newValue: mmdbtype.Map{
				"zero":    negativeZero,
				"sibling": mmdbtype.String("same"),
			},
		},
		{
			name: "the signed zero and a sibling change",
			newValue: mmdbtype.Map{
				"zero":    negativeZero,
				"sibling": mmdbtype.String("changed"),
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tree := newTestTree(t, "mmdbwriter-signed-zero")

			prefix := netip.MustParsePrefix("1.0.0.0/8")
			require.NoError(t, tree.Insert(prefix, mmdbtype.Map{
				"zero":    mmdbtype.Float64(0),
				"sibling": mmdbtype.String("same"),
			}))
			require.NoError(t, tree.InsertPureFunc(prefix, test.newValue, inserter.DeepMerge))

			_, value := tree.Get(netip.MustParseAddr("1.2.3.4"))
			stored := float64(value.(mmdbtype.Map)["zero"].(mmdbtype.Float64))
			assert.True(t, math.Signbit(stored),
				"the inserted negative zero was replaced by the existing positive zero")
		})
	}

	t.Run("the sign survives encoding and a reader", func(t *testing.T) {
		tree := newTestTree(t, "mmdbwriter-signed-zero")

		prefix := netip.MustParsePrefix("1.0.0.0/8")
		require.NoError(t, tree.Insert(prefix, mmdbtype.Float64(0)))
		require.NoError(t, tree.Insert(prefix, negativeZero))

		var buf bytes.Buffer
		_, writeErr := tree.WriteTo(&buf)
		require.NoError(t, writeErr)

		reader, err := maxminddb.OpenBytes(buf.Bytes())
		require.NoError(t, err)
		defer func() { require.NoError(t, reader.Close()) }()

		var stored float64
		require.NoError(t, reader.Lookup(netip.MustParseAddr("1.2.3.4")).Decode(&stored))
		assert.True(t, math.Signbit(stored),
			"the negative zero did not survive encoding")
	})

	t.Run("a plain insert also keeps the new sign", func(t *testing.T) {
		tree := newTestTree(t, "mmdbwriter-signed-zero")

		prefix := netip.MustParsePrefix("1.0.0.0/8")
		require.NoError(t, tree.Insert(prefix, mmdbtype.Float64(0)))
		require.NoError(t, tree.Insert(prefix, negativeZero))

		_, value := tree.Get(netip.MustParseAddr("1.2.3.4"))
		assert.True(t, math.Signbit(float64(value.(mmdbtype.Float64))))
	})
}

// TestNewRejectsUnsupportedOptions covers the Options validation in New. An
// unsupported record size previously reached serialization, where a negative
// value panicked in make and other values failed only after bytes had already
// been written.
func TestNewRejectsUnsupportedOptions(t *testing.T) {
	tests := []struct {
		name    string
		options Options
		errText string
	}{
		{
			name:    "record size below the supported range",
			options: Options{RecordSize: 20},
			errText: "unsupported RecordSize: 20",
		},
		{
			name:    "record size between supported values",
			options: Options{RecordSize: 30},
			errText: "unsupported RecordSize: 30",
		},
		{
			name:    "negative record size",
			options: Options{RecordSize: -8},
			errText: "unsupported RecordSize: -8",
		},
		{
			name:    "negative build epoch",
			options: Options{BuildEpoch: -1},
			errText: "BuildEpoch must not be negative: -1",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			options := test.options
			options.DatabaseType = "mmdbwriter-options"
			options.Description = map[string]string{"en": "Test database"}

			tree, err := New(options)

			require.Error(t, err)
			assert.Nil(t, tree)
			assert.Contains(t, err.Error(), test.errText)
		})
	}
}

// TestNewAcceptsSupportedRecordSizes is the control for
// TestNewRejectsUnsupportedOptions.
func TestNewAcceptsSupportedRecordSizes(t *testing.T) {
	for _, recordSize := range []int{24, 28, 32} {
		t.Run(strconv.Itoa(recordSize), func(t *testing.T) {
			_, err := New(Options{
				DatabaseType: "mmdbwriter-options",
				Description:  map[string]string{"en": "Test database"},
				RecordSize:   recordSize,
			})
			require.NoError(t, err)
		})
	}
}

func TestRecordSizeFor(t *testing.T) {
	tests := []struct {
		maxValue   int64
		recordSize int
		want       int
	}{
		{0, 0, 24},
		{1<<24 - 1, 0, 24},
		{1 << 24, 0, 28},
		{1<<28 - 1, 0, 28},
		{1 << 28, 0, 32},
		{1<<32 - 1, 0, 32},
		{1<<24 - 1, 24, 24},
		{0, 28, 28},
		{1 << 24, 28, 28},
		{1<<32 - 1, 32, 32},
	}
	for _, tc := range tests {
		got, err := recordSizeFor(tc.maxValue, tc.recordSize)
		require.NoError(t, err, "max value %d, record size %d", tc.maxValue, tc.recordSize)
		assert.Equal(t, tc.want, got, "max value %d, record size %d", tc.maxValue, tc.recordSize)
	}

	const increaseHint = "set RecordSize to 0"
	errorTests := []struct {
		maxValue   int64
		recordSize int
		bits       string
		hint       bool
	}{
		{1 << 32, 0, "32-bit", false},
		{1 << 24, 24, "24-bit", true},
		// A value too large for any size still names the configured size.
		{1 << 32, 24, "24-bit", true},
		{1 << 28, 28, "28-bit", true},
		{1 << 32, 32, "32-bit", false},
	}
	for _, tc := range errorTests {
		_, err := recordSizeFor(tc.maxValue, tc.recordSize)
		require.ErrorContains(t, err, "exceeded record capacity",
			"max value %d, record size %d", tc.maxValue, tc.recordSize)
		require.ErrorContains(t, err, tc.bits)
		if tc.hint {
			require.ErrorContains(t, err, increaseHint)
		} else {
			require.NotContains(t, err.Error(), increaseHint)
			require.ErrorContains(t, err, "reduce the size of the database")
		}
	}
}

func TestDefaultRecordSizeIsSmallestThatFits(t *testing.T) {
	small := netip.MustParsePrefix("2.0.0.0/8")
	largePrefix := func(i byte) netip.Prefix {
		return netip.PrefixFrom(netip.AddrFrom4([4]byte{1, 0, i, 0}), 24)
	}
	// The large values come first in the data section, and together they take
	// more than 2^24 bytes, so the small value's offset needs 28 bits. Each one
	// stays under the reader's 2 MiB decode budget.
	requireSmall := func(reader *maxminddb.Reader) {
		t.Helper()
		var got string
		require.NoError(t, reader.Lookup(small.Addr()).Decode(&got))
		assert.Equal(t, "small", got)
	}

	tree := recordSizeTree(t, 0)
	require.NoError(t, tree.Insert(small, mmdbtype.String("small")))
	db := writeTreeBytes(t, tree)
	reader := openDB(t, db)
	require.NoError(t, reader.Verify())
	assert.EqualValues(t, 24, reader.Metadata.RecordSize)
	// Only the size choice differs between the modes, so one comparison with a
	// pinned write of the same tree is enough.
	tree.recordSize = 24
	assert.True(t, bytes.Equal(writeTreeBytes(t, tree), db),
		"the default write differs from a 24-bit write")
	tree.recordSize = 0

	// A later insert that grows the data section gets a bigger size.
	for i := range byte(17) {
		value := make(mmdbtype.Bytes, 1<<20)
		value[0] = i
		require.NoError(t, tree.Insert(largePrefix(i), value))
	}
	// This skips Verify on the 17 MiB database. The 28-bit cases of
	// TestTreeInsertAndGet verify the encoding.
	reader = openDB(t, writeTreeBytes(t, tree))
	assert.EqualValues(t, 28, reader.Metadata.RecordSize)
	var gotLarge []byte
	require.NoError(t, reader.Lookup(netip.MustParseAddr("1.0.16.1")).Decode(&gotLarge))
	assert.Len(t, gotLarge, 1<<20)
	assert.Equal(t, byte(16), gotLarge[0])
	requireSmall(reader)

	// Removing the large values shrinks the data section, so the next write
	// gets a smaller size.
	for i := range byte(17) {
		require.NoError(t, tree.Insert(largePrefix(i), nil))
	}
	db = writeTreeBytes(t, tree)
	reader = openDB(t, db)
	require.NoError(t, reader.Verify())
	assert.EqualValues(t, 24, reader.Metadata.RecordSize)
	requireSmall(reader)
}

// TestDefaultRecordSizeBoundary checks the 24-bit limit to the byte.
func TestDefaultRecordSizeBoundary(t *testing.T) {
	build := func(length, recordSize int) *Tree {
		tree := recordSizeTree(t, recordSize)
		value := make(mmdbtype.Bytes, length)
		require.NoError(t, tree.Insert(netip.MustParsePrefix("1.0.0.0/8"), value))
		require.NoError(t, tree.Insert(
			netip.MustParsePrefix("2.0.0.0/8"),
			mmdbtype.String("small"),
		))
		return tree
	}

	// The large value comes first in the data section, so the offset of the
	// small value is the size of the large one: a control byte, the size
	// bytes, and the payload. The node count does not depend on the length.
	probe := build(1, 0)
	probe.finalize()
	const limit = 1<<24 - 1
	_, _, sizeBytes := ctrlsize.Split(limit)
	boundaryLength := limit - probe.nodeCount - len(dataSectionSeparator) - 1 - sizeBytes
	for _, length := range []int{boundaryLength, boundaryLength + 1} {
		_, _, got := ctrlsize.Split(length)
		require.Equal(t, sizeBytes, got, "size bytes for length %d", length)
	}

	for _, tc := range []struct {
		length int
		want   uint
	}{
		{boundaryLength, 24},
		{boundaryLength + 1, 28},
	} {
		tree := build(tc.length, 0)
		// The value is larger than the reader's decode budget, so this reads
		// only the metadata and does not call Verify.
		reader := openDB(t, writeTreeBytes(t, tree))
		assert.Equal(t, tc.want, reader.Metadata.RecordSize, "length %d", tc.length)

		// A pinned 24-bit write succeeds exactly when the default chooses 24.
		tree.recordSize = 24
		if tc.want == 24 {
			_, err := tree.WriteTo(io.Discard)
			require.NoError(t, err, "length %d", tc.length)
			continue
		}
		// A database that does not fit writes nothing.
		var partial bytes.Buffer
		n, err := tree.WriteTo(&partial)
		require.ErrorContains(t, err, "exceeded record capacity", "length %d", tc.length)
		assert.Zero(t, n)
		assert.Zero(t, partial.Len())
	}
}

func TestLoadChoosesSmallestRecordSize(t *testing.T) {
	source := recordSizeTree(t, 28)
	prefix := netip.MustParsePrefix("1.2.3.0/24")
	require.NoError(t, source.Insert(prefix, mmdbtype.String("value")))

	tree, err := Load(writeTempDB(t, source), Options{IncludeReservedNetworks: true})
	require.NoError(t, err)
	reader := openDB(t, writeTreeBytes(t, tree))
	require.NoError(t, reader.Verify())
	assert.EqualValues(t, 24, reader.Metadata.RecordSize)

	var got string
	require.NoError(t, reader.Lookup(prefix.Addr()).Decode(&got))
	assert.Equal(t, "value", got)
}

// TestInsertNilValueRemovesRecord verifies that the default inserter removes
// the record and releases its value when given nil.
func TestInsertNilValueRemovesRecord(t *testing.T) {
	tree := newTestTree(t, "mmdbwriter-insert-nil")

	prefix := netip.MustParsePrefix("1.0.0.0/8")
	require.NoError(t, tree.Insert(prefix, mmdbtype.String("value")))
	require.Equal(t, 1, liveValueNodeCount(tree.valueStore))

	require.NoError(t, tree.Insert(prefix, nil))

	_, value := tree.Get(netip.MustParseAddr("1.2.3.4"))
	assert.Nil(t, value)
	assert.Zero(t, liveValueNodeCount(tree.valueStore), "the removed value was not released")
}

// TestInserterNilResultOverEmptySpaceIsNoOp covers the guard for an inserter
// that returns nil for a network nothing covers. Without it the tree gains a
// data record with no value, which nil-dereferences when written.
func TestInserterNilResultOverEmptySpaceIsNoOp(t *testing.T) {
	tests := []struct {
		name   string
		insert func(*Tree) error
	}{
		{
			name: "InsertFunc",
			insert: func(tree *Tree) error {
				return tree.InsertFunc(
					netip.MustParsePrefix("9.9.9.0/24"),
					mmdbtype.String("ignored"),
					func(_, _ mmdbtype.DataType, _ inserter.Metadata) (mmdbtype.DataType, error) {
						return nil, nil
					},
				)
			},
		},
		{
			name: "InsertPureFunc",
			insert: func(tree *Tree) error {
				return tree.InsertPureFunc(
					netip.MustParsePrefix("9.9.9.0/24"),
					mmdbtype.String("ignored"),
					inserter.Remove,
				)
			},
		},
		{
			name: "InsertRangePureFunc",
			insert: func(tree *Tree) error {
				return tree.InsertRangePureFunc(
					netip.MustParseAddr("9.9.9.0"),
					netip.MustParseAddr("9.9.9.255"),
					mmdbtype.String("ignored"),
					inserter.Remove,
				)
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tree := newTestTree(t, "mmdbwriter-empty-space")

			require.NoError(t, test.insert(tree))

			_, value := tree.Get(netip.MustParseAddr("9.9.9.1"))
			assert.Nil(t, value)
			assert.Zero(t, liveValueNodeCount(tree.valueStore))

			var buf bytes.Buffer
			_, writeErr := tree.WriteTo(&buf)
			require.NoError(t, writeErr, "the tree could not be written")
		})
	}
}

// TestInsertReportsNilNestedValueError covers the intern failure for a nil
// nested value, which is the path a plain Insert takes.
func TestInsertReportsNilNestedValueError(t *testing.T) {
	tree := newTestTree(t, "mmdbwriter-identity-error")

	err := tree.Insert(
		netip.MustParsePrefix("1.0.0.0/8"),
		mmdbtype.Map{"u": (*mmdbtype.Uint128)(nil)},
	)

	require.Error(t, err)
	assert.Contains(t, err.Error(), `interning value for map key "u"`)
	assert.Contains(t, err.Error(), "cannot intern a nil *mmdbtype.Uint128")
	// The failed insertion must not retain a partially interned value.
	assert.Zero(t, liveValueNodeCount(tree.valueStore))
}

// newTestTree builds the tree shape most tests want. Tests that depend on a
// particular option set it explicitly instead.
// writeTempDB serializes the tree to a file in the test's temp directory and
// returns its path. The directory is removed when the test ends.
func writeTempDB(tb testing.TB, tree *Tree) string {
	tb.Helper()
	file, err := os.CreateTemp(tb.TempDir(), "mmdbwriter-*.mmdb")
	require.NoError(tb, err)
	_, err = tree.WriteTo(file)
	require.NoError(tb, err)
	require.NoError(tb, file.Close())
	return file.Name()
}

// writeTempFile writes raw database bytes to a file in the test's temp
// directory and returns its path.
func writeTempFile(t *testing.T, data []byte) string {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "mmdbwriter-*.mmdb")
	require.NoError(t, err)
	_, err = file.Write(data)
	require.NoError(t, err)
	require.NoError(t, file.Close())
	return file.Name()
}

func newTestTree(t *testing.T, databaseType string) *Tree {
	t.Helper()

	tree, err := New(testTreeOptions(databaseType))
	require.NoError(t, err)
	return tree
}

// testTreeOptions returns the options that newTestTree uses.
func testTreeOptions(databaseType string) Options {
	return Options{
		DatabaseType:            databaseType,
		Description:             map[string]string{"en": "Test database"},
		IPVersion:               4,
		RecordSize:              24,
		IncludeReservedNetworks: true,
	}
}

// recordSizeTree returns an IPv4 tree with a fixed build epoch, so that writes
// with different record size options can be compared byte for byte.
func recordSizeTree(t *testing.T, recordSize int) *Tree {
	t.Helper()

	opts := testTreeOptions("mmdbwriter-record-size")
	opts.BuildEpoch = 1
	opts.RecordSize = recordSize
	tree, err := New(opts)
	require.NoError(t, err)
	return tree
}

// openDB opens db and closes it when the test ends.
func openDB(t *testing.T, db []byte) *maxminddb.Reader {
	t.Helper()

	reader, err := maxminddb.OpenBytes(db)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	return reader
}

func requireTreeLookup(t *testing.T, candidate, control *Tree, address netip.Addr) {
	t.Helper()
	expectedPrefix, expectedValue := control.Get(address)
	actualPrefix, actualValue := candidate.Get(address)
	require.Equal(t, expectedPrefix, actualPrefix, "lookup boundary for %s", address)
	require.Equal(t, expectedValue, actualValue, "lookup value for %s", address)
}

func requireTreeOutput(t *testing.T, candidate, control *Tree) {
	t.Helper()
	require.NoError(t, candidate.auditValueStore())
	require.NoError(t, control.auditValueStore())
	expected := writeTreeBytes(t, control)
	actual := writeTreeBytes(t, candidate)
	require.Equal(t, expected, actual)
	reader, err := maxminddb.OpenBytes(actual)
	require.NoError(t, err)
	defer reader.Close()
	require.NoError(t, reader.Verify())
}
