package memory

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/pkg/storage"
	"github.com/openfga/openfga/pkg/storage/test"
	"github.com/openfga/openfga/pkg/tuple"
)

func TestMemdbStorage(t *testing.T) {
	ds := New()
	test.RunAllTests(t, ds)
}

func TestStaticTupleIterator(t *testing.T) {
	t.Run("empty_iterator", func(t *testing.T) {
		tests := []struct {
			name  string
			mixed bool
		}{
			{
				name:  "next_only",
				mixed: false,
			},
			{
				name:  "mixed",
				mixed: true,
			},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				iter := &staticIterator{
					records: []*storage.TupleRecord{},
				}
				defer iter.Stop()
				if tt.mixed {
					_, err := iter.Head(context.Background())
					require.ErrorIs(t, err, storage.ErrIteratorDone)
				}
				_, err := iter.Next(context.Background())
				require.ErrorIs(t, err, storage.ErrIteratorDone)
				if tt.mixed {
					_, err := iter.Head(context.Background())
					require.ErrorIs(t, err, storage.ErrIteratorDone)
				}
			})
		}
	})
}

func TestStaticTupleIteratorNoRace(t *testing.T) {
	t.Run("next_only", func(t *testing.T) {
		now := timestamppb.Now()

		iter := &staticIterator{
			records: []*storage.TupleRecord{
				{
					Store:      "store",
					ObjectType: "document",
					ObjectID:   "1",
					Relation:   "viewer",
					User:       "user:jon",
					Ulid:       ulid.MustNew(ulid.Timestamp(now.AsTime()), ulid.DefaultEntropy()).String(),
					InsertedAt: now.AsTime(),
				},
				{
					Store:            "store",
					ObjectType:       "document",
					ObjectID:         "1",
					Relation:         "viewer",
					User:             "user:jon",
					ConditionName:    "condition",
					ConditionContext: &structpb.Struct{},
					Ulid:             ulid.MustNew(ulid.Timestamp(now.AsTime()), ulid.DefaultEntropy()).String(),
					InsertedAt:       now.AsTime(),
				},
			},
		}
		defer iter.Stop()

		var wg errgroup.Group

		wg.Go(func() error {
			_, err := iter.Next(context.Background())
			return err
		})

		wg.Go(func() error {
			_, err := iter.Next(context.Background())
			return err
		})

		err := wg.Wait()
		require.NoError(t, err)
	})
	t.Run("mixing_head_next", func(t *testing.T) {
		now := timestamppb.Now()
		const numIterator = 50

		tupleRecords := make([]*storage.TupleRecord, numIterator)
		for i := 0; i < numIterator; i++ {
			tupleRecords[i] = &storage.TupleRecord{
				Store:            "store",
				ObjectType:       "document",
				ObjectID:         strconv.Itoa(i),
				Relation:         "viewer",
				User:             "user:jon",
				ConditionName:    "condition",
				ConditionContext: &structpb.Struct{},
				Ulid:             ulid.MustNew(ulid.Timestamp(now.AsTime()), ulid.DefaultEntropy()).String(),
				InsertedAt:       now.AsTime(),
			}
		}
		iter := &staticIterator{
			records: tupleRecords,
		}
		defer iter.Stop()

		var wg errgroup.Group

		for i := 0; i < numIterator; i++ {
			wg.Go(func() error {
				_, err := iter.Head(context.Background())
				return err
			})
		}
		// important that when we call next, we will have 1 less
		// element because we don't want to be done.
		for i := 0; i < numIterator-1; i++ {
			wg.Go(func() error {
				_, err := iter.Next(context.Background())
				return err
			})
		}
		err := wg.Wait()
		require.NoError(t, err)
	})
}

func TestStaticTupleIteratorContextCanceled(t *testing.T) {
	tests := []struct {
		_name string
		next  bool
	}{
		{
			_name: "next",
			next:  true,
		},
		{
			_name: "head",
			next:  false,
		},
	}
	for _, tt := range tests {
		t.Run(tt._name, func(t *testing.T) {
			iter := &staticIterator{
				records: []*storage.TupleRecord{
					{
						ObjectType: "document",
						ObjectID:   "1",
						Relation:   "viewer",
						User:       "user:jon",
					},
				},
			}
			defer iter.Stop()

			ctx, cancel := context.WithCancel(context.Background())

			var err error
			if tt.next {
				_, err = iter.Next(ctx)
			} else {
				_, err = iter.Head(ctx)
			}
			require.NoError(t, err)

			cancel()

			if tt.next {
				_, err = iter.Next(ctx)
			} else {
				_, err = iter.Head(ctx)
			}
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}

func TestStaticTupleIteratorContextDeadlineExceeded(t *testing.T) {
	tests := []struct {
		_name string
		next  bool
	}{
		{
			_name: "next",
			next:  true,
		},
		{
			_name: "head",
			next:  false,
		},
	}
	for _, tt := range tests {
		t.Run(tt._name, func(t *testing.T) {
			iter := &staticIterator{
				records: []*storage.TupleRecord{
					{
						ObjectType: "document",
						ObjectID:   "1",
						Relation:   "viewer",
						User:       "user:jon",
					},
				},
			}
			defer iter.Stop()

			deadlineCtx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			defer cancel()

			var err error

			if tt.next {
				_, err = iter.Next(deadlineCtx)
			} else {
				_, err = iter.Head(deadlineCtx)
			}
			require.NoError(t, err)

			time.Sleep(2 * time.Second)

			if tt.next {
				_, err = iter.Next(deadlineCtx)
			} else {
				_, err = iter.Head(deadlineCtx)
			}
			require.ErrorIs(t, err, context.DeadlineExceeded)
		})
	}
}

func TestTupleRecordMatchTupleKey(t *testing.T) {
	var testCases = map[string]struct {
		target *openfgav1.TupleKey
		source *storage.TupleRecord
		match  bool
	}{
		`no_match_in_user`: {
			target: tuple.NewTupleKey("document:x", "viewer", "user:1"),
			source: &storage.TupleRecord{
				ObjectType: "document",
				ObjectID:   "x",
				Relation:   "viewer",
				User:       "user:2",
			},
			match: false,
		},
		`no_match_in_relation`: {
			target: tuple.NewTupleKey("document:x", "viewer", "user:1"),
			source: &storage.TupleRecord{
				ObjectType: "document",
				ObjectID:   "x",
				Relation:   "writer",
				User:       "user:1",
			},
			match: false,
		},
		`no_match_in_object_type`: {
			target: tuple.NewTupleKey("document", "viewer", "user:1"),
			source: &storage.TupleRecord{
				ObjectType: "group",
				ObjectID:   "x",
				Relation:   "viewer",
				User:       "user:1",
			},
			match: false,
		},
		`no_match_in_object_id`: {
			target: tuple.NewTupleKey("document:x", "viewer", "user:1"),
			source: &storage.TupleRecord{
				ObjectType: "document",
				ObjectID:   "z",
				Relation:   "viewer",
				User:       "user:1",
			},
			match: false,
		},
		`match`: {
			target: tuple.NewTupleKey("document:x", "viewer", "user:1"),
			source: &storage.TupleRecord{
				ObjectType: "document",
				ObjectID:   "x",
				Relation:   "viewer",
				User:       "user:1",
			},
			match: true,
		},
		`match_user_type`: {
			target: tuple.NewTupleKey("document:x", "viewer", "user:"),
			source: &storage.TupleRecord{
				ObjectType: "document",
				ObjectID:   "x",
				Relation:   "viewer",
				User:       "user:1",
			},
			match: true,
		},
	}
	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, test.match, match(test.source, test.target))
		})
	}
}

func TestFindTupleKey(t *testing.T) {
	var testCases = map[string]struct {
		records  []*storage.TupleRecord
		tupleKey *openfgav1.TupleKey
		found    bool
	}{
		`not_find`: {
			tupleKey: tuple.NewTupleKey("document:x", "viewer", "user:1"),
			records: []*storage.TupleRecord{{
				ObjectType: "document",
				ObjectID:   "x",
				Relation:   "viewer",
				User:       "user:2",
			}},
			found: false,
		},
		`find`: {
			tupleKey: tuple.NewTupleKey("document:x", "viewer", "user:1"),
			records: []*storage.TupleRecord{{
				ObjectType: "document",
				ObjectID:   "x",
				Relation:   "viewer",
				User:       "user:1",
			}},
			found: true,
		},
	}
	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			found := find(test.records, test.tupleKey) != nil
			require.Equal(t, test.found, found)
		})
	}
}

func TestReadChangesSortsByULID(t *testing.T) {
	tests := []struct {
		name       string
		sortDesc   bool
		firstPage  []string
		secondPage []string
	}{
		{
			name:       "ascending",
			firstPage:  []string{"user:1", "user:2"},
			secondPage: []string{"user:3"},
		},
		{
			name:       "descending",
			sortDesc:   true,
			firstPage:  []string{"user:3", "user:2"},
			secondPage: []string{"user:1"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ds := New().(*MemoryBackend)
			ulids := []string{
				"01ARZ3NDEKTSV4RRFFQ69G5FAV",
				"01ARZ3NDEKTSV4RRFFQ69G5FAW",
				"01ARZ3NDEKTSV4RRFFQ69G5FAX",
			}

			// Append the changes out of ULID order to simulate entropy resets.
			for _, i := range []int{2, 0, 1} {
				ds.changes["store"] = append(ds.changes["store"], &tupleChangeRec{
					Change: &openfgav1.TupleChange{
						TupleKey:  tuple.NewTupleKey("document:1", "viewer", "user:"+strconv.Itoa(i+1)),
						Timestamp: timestamppb.Now(),
					},
					Ulid: ulid.MustParse(ulids[i]),
				})
			}

			opts := storage.ReadChangesOptions{
				Pagination: storage.NewPaginationOptions(2, ""),
				SortDesc:   test.sortDesc,
			}
			first, token, err := ds.ReadChanges(context.Background(), "store", storage.ReadChangesFilter{}, opts)
			require.NoError(t, err)
			require.Equal(t, test.firstPage, changeUsers(first))

			opts.Pagination = storage.NewPaginationOptions(2, token)
			second, _, err := ds.ReadChanges(context.Background(), "store", storage.ReadChangesFilter{}, opts)
			require.NoError(t, err)
			require.Equal(t, test.secondPage, changeUsers(second))
		})
	}
}

func TestWriteChangesAreMonotonic(t *testing.T) {
	const numWrites = 16

	ds := New().(*MemoryBackend)
	writes := make(storage.Writes, 0, numWrites)
	for i := range numWrites {
		writes = append(writes, tuple.NewTupleKey(
			"document:1",
			"viewer",
			"user:"+strconv.Itoa(i+1),
		))
	}

	require.NoError(t, ds.Write(context.Background(), "store", nil, writes))

	changes := ds.changes["store"]
	require.Len(t, changes, numWrites)
	for i := 1; i < len(changes); i++ {
		require.Positive(t, changes[i].Ulid.Compare(changes[i-1].Ulid))
	}
}

func changeUsers(changes []*openfgav1.TupleChange) []string {
	users := make([]string, 0, len(changes))
	for _, change := range changes {
		users = append(users, change.GetTupleKey().GetUser())
	}
	return users
}
