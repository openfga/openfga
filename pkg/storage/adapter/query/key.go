package query

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"reflect"
	"time"

	"github.com/openfga/openfga/pkg/storage/adapter/ast"
	"github.com/openfga/openfga/pkg/storage/cache/keys"
)

var ErrUnkeyable = errors.New("query: cannot key statement")

// Key returns a hash of s such that statements with equal keys select the same rows. It returns
// an error wrapping ErrUnkeyable for nodes or values it cannot encode.
func (s *Statement) Key() (string, error) {
	b := keys.GetBuilder()
	defer b.Close()
	e := keyEncoder{b.Builder}
	if err := e.selectStmt(&s.Select); err != nil {
		return "", err
	}

	d := keys.GetDigest()
	defer d.Close()
	_, _ = d.Write(b.Bytes())
	b.Reset()
	b.EncodeUint64(d.Sum64())
	return b.Key().String(), nil
}

// Each node is written as its tag followed by its fields in declaration order. An absent node is
// tagNil, so optional slots need no separate presence marker.
const (
	tagNil byte = iota
	tagCol
	tagBind
	tagLit // distinct from tagBind: backends render literals in ways a bind does not
	tagSetBind
	tagCompare
	tagLike
	tagBetween
	tagIsNull
	tagIn
	tagQuantified
	tagExists
	tagLogical
	tagNot
	tagConstPred
	tagSubjectKind
	tagCast
	tagFunc
	tagJSONObject
	tagAgg
	tagCaseSearched
	tagCaseSimple
	tagAlias
	tagSubquery
)

// Value kinds follow driver conversion: every signed integer becomes int64, so int(1) and
// int64(1) share a key, while int64(1) and "1" do not.
const (
	valNull byte = iota
	valString
	valBytes
	valInt
	valUint
	valFloat
	valTime
	valNilBytes   // drivers can bind a nil slice as NULL, unlike an empty one
	valFloat32Lit // a float32 literal renders at float32 precision
)

type keyEncoder struct{ b *keys.Builder }

func (e keyEncoder) selectStmt(s *ast.Select) error {
	if s == nil {
		return fmt.Errorf("%w: nil Select", ErrUnkeyable)
	}
	e.b.EncodeBool(s.Distinct)
	if err := keyNodes(e, s.Columns); err != nil {
		return err
	}
	e.b.EncodeArrayHeader(len(s.From))
	for _, t := range s.From {
		e.b.EncodeString(t.Alias)
	}
	e.b.EncodeArrayHeader(len(s.Joins))
	for _, j := range s.Joins {
		e.b.EncodeUint64(uint64(j.Type))
		e.b.EncodeString(j.Table.Alias)
		if err := e.node(j.On); err != nil {
			return err
		}
	}
	if err := e.node(s.Where); err != nil {
		return err
	}
	if err := keyNodes(e, s.GroupBy); err != nil {
		return err
	}
	if err := e.node(s.Having); err != nil {
		return err
	}
	e.b.EncodeArrayHeader(len(s.OrderBy))
	for _, o := range s.OrderBy {
		if err := e.node(o.Expr); err != nil {
			return err
		}
		e.b.EncodeUint64(uint64(o.Dir))
	}
	e.optUint(s.Limit)
	e.optUint(s.Offset)
	return nil
}

func (e keyEncoder) optUint(p *uint64) {
	if p == nil {
		e.b.EncodeNull()
		return
	}
	e.b.EncodeUint64(*p)
}

func keyNodes[T ast.Node](e keyEncoder, ns []T) error {
	e.b.EncodeArrayHeader(len(ns))
	for _, n := range ns {
		if err := e.node(n); err != nil {
			return err
		}
	}
	return nil
}

func (e keyEncoder) seq(ns ...ast.Node) error {
	for _, n := range ns {
		if err := e.node(n); err != nil {
			return err
		}
	}
	return nil
}

// node switches on value types only: pointer nodes and unknown types are unkeyable rather than
// guessed at.
func (e keyEncoder) node(n ast.Node) error {
	switch x := n.(type) {
	case nil:
		e.b.EncodeByte(tagNil)
	case ast.ColNode:
		e.b.EncodeByte(tagCol)
		e.b.EncodeString(x.Alias)
		e.b.EncodeUint64(uint64(x.Name))
	case ast.BindNode:
		e.b.EncodeByte(tagBind)
		return e.value(x.Value, false)
	case ast.LitNode:
		e.b.EncodeByte(tagLit)
		return e.value(x.Value, true)
	case ast.SetBindNode:
		e.b.EncodeByte(tagSetBind)
		e.b.EncodeArrayHeader(len(x.Elems))
		for _, v := range x.Elems {
			if err := e.value(v, false); err != nil {
				return err
			}
		}
	case ast.CompareNode:
		e.b.EncodeByte(tagCompare)
		e.b.EncodeUint64(uint64(x.Op))
		return e.seq(x.Left, x.Right)
	case ast.LikeNode:
		e.b.EncodeByte(tagLike)
		return e.seq(x.Left, x.Pattern)
	case ast.BetweenNode:
		e.b.EncodeByte(tagBetween)
		return e.seq(x.Inner, x.Lo, x.Hi)
	case ast.IsNullNode:
		e.b.EncodeByte(tagIsNull)
		return e.node(x.Inner)
	case ast.InNode:
		e.b.EncodeByte(tagIn)
		if err := e.node(x.Left); err != nil {
			return err
		}
		return keyNodes(e, x.Elems)
	case ast.QuantifiedNode:
		e.b.EncodeByte(tagQuantified)
		e.b.EncodeUint64(uint64(x.Op))
		e.b.EncodeUint64(uint64(x.Q))
		return e.seq(x.Left, x.Set)
	case ast.ExistsNode:
		e.b.EncodeByte(tagExists)
		return e.selectStmt(x.Stmt)
	case ast.LogicalNode:
		e.b.EncodeByte(tagLogical)
		e.b.EncodeUint64(uint64(x.Op))
		return keyNodes(e, x.Parts)
	case ast.NotNode:
		e.b.EncodeByte(tagNot)
		return e.node(x.Inner)
	case ast.ConstPredNode:
		e.b.EncodeByte(tagConstPred)
		e.b.EncodeBool(x.Value)
	case ast.SubjectKindNode:
		e.b.EncodeByte(tagSubjectKind)
		e.b.EncodeString(x.Alias)
		e.b.EncodeUint64(uint64(x.Kinds))
	case ast.CastNode:
		e.b.EncodeByte(tagCast)
		e.b.EncodeUint64(uint64(x.Type))
		return e.node(x.Inner)
	case ast.FuncNode:
		e.b.EncodeByte(tagFunc)
		e.b.EncodeUint64(uint64(x.Fn))
		return keyNodes(e, x.Args)
	case ast.JSONObjectNode:
		e.b.EncodeByte(tagJSONObject)
		e.b.EncodeArrayHeader(len(x.Pairs))
		for _, p := range x.Pairs {
			if err := e.seq(p.Key, p.Value); err != nil {
				return err
			}
		}
	case ast.AggNode:
		e.b.EncodeByte(tagAgg)
		e.b.EncodeUint64(uint64(x.Fn))
		e.b.EncodeBool(x.Distinct)
		if err := keyNodes(e, x.Args); err != nil {
			return err
		}
		return e.node(x.Filter)
	case ast.CaseSearchedNode:
		e.b.EncodeByte(tagCaseSearched)
		e.b.EncodeArrayHeader(len(x.Branches))
		for _, br := range x.Branches {
			if err := e.seq(br.When, br.Then); err != nil {
				return err
			}
		}
		return e.node(x.Else)
	case ast.CaseSimpleNode:
		e.b.EncodeByte(tagCaseSimple)
		if err := e.node(x.Base); err != nil {
			return err
		}
		e.b.EncodeArrayHeader(len(x.Branches))
		for _, br := range x.Branches {
			if err := e.seq(br.When, br.Then); err != nil {
				return err
			}
		}
		return e.node(x.Else)
	case ast.AliasNode:
		e.b.EncodeByte(tagAlias)
		e.b.EncodeString(x.Alias)
		return e.node(x.Inner)
	case ast.SubqueryNode:
		e.b.EncodeByte(tagSubquery)
		return e.selectStmt(x.Stmt)
	default:
		return fmt.Errorf("%w: node %T", ErrUnkeyable, n)
	}
	return nil
}

// value encodes v as a bind, or as a literal when lit is set.
func (e keyEncoder) value(v any, lit bool) error {
	switch x := v.(type) {
	case nil:
		e.b.EncodeByte(valNull)
	case string:
		e.putString(x)
	case []byte:
		e.putBytes(x)
	case int64:
		e.putInt(x)
	case int:
		e.putInt(int64(x))
	case int32:
		e.putInt(int64(x))
	case uint64:
		e.putUint(x)
	case float64:
		e.putFloat(x)
	case time.Time:
		// Location stays in the key: drivers can render the same instant differently per zone.
		e.b.EncodeByte(valTime)
		e.b.EncodeUint64(uint64(x.Unix()))
		e.b.EncodeUint64(uint64(x.Nanosecond()))
		e.b.EncodeString(x.Location().String())
		_, offset := x.Zone() // unnamed fixed zones share an empty location name
		e.b.EncodeUint64(uint64(int64(offset)))
	default:
		return e.reflectValue(v, lit)
	}
	return nil
}

// reflectValue covers named and less common types, matching how drivers convert them by kind.
func (e keyEncoder) reflectValue(v any, lit bool) error {
	// A driver binds what Value returns, which need not match the underlying value.
	if _, ok := v.(driver.Valuer); ok {
		return fmt.Errorf("%w: driver.Valuer %T", ErrUnkeyable, v)
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.String:
		e.putString(rv.String())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		e.putInt(rv.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		e.putUint(rv.Uint())
	case reflect.Float32:
		if lit {
			e.b.EncodeByte(valFloat32Lit)
			e.b.EncodeUint64(uint64(math.Float32bits(float32(rv.Float()))))
			return nil
		}
		e.putFloat(rv.Float())
	case reflect.Float64:
		e.putFloat(rv.Float())
	case reflect.Slice:
		if rv.Type().Elem().Kind() != reflect.Uint8 {
			return fmt.Errorf("%w: value %T", ErrUnkeyable, v)
		}
		e.putBytes(rv.Bytes())
	default:
		return fmt.Errorf("%w: value %T", ErrUnkeyable, v)
	}
	return nil
}

func (e keyEncoder) putString(s string) {
	e.b.EncodeByte(valString)
	e.b.EncodeString(s)
}

func (e keyEncoder) putBytes(b []byte) {
	if b == nil {
		e.b.EncodeByte(valNilBytes)
		return
	}
	e.b.EncodeByte(valBytes)
	e.b.EncodeBytes(b)
}

func (e keyEncoder) putInt(i int64) {
	e.b.EncodeByte(valInt)
	e.b.EncodeUint64(uint64(i))
}

func (e keyEncoder) putUint(u uint64) {
	e.b.EncodeByte(valUint)
	e.b.EncodeUint64(u)
}

func (e keyEncoder) putFloat(f float64) {
	e.b.EncodeByte(valFloat)
	e.b.EncodeUint64(math.Float64bits(f))
}
