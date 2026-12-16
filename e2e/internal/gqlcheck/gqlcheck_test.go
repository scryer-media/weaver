// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package gqlcheck

import (
	"strings"
	"testing"
)

const testSDL = `
"""
A thing.
"""
type Thing {
	id: Int!
	name: String!
	kind: Kind
	parts(first: Int, after: String): [Part!]!
	old: Int @deprecated(reason: "gone")
}

type Part { id: Int! }

enum Kind {
	"""
	One.
	"""
	ONE
	TWO
}

input ThingInput {
	name: String!
	tags: [String!]!
	kind: Kind
	flag: Boolean! = false
	source: SourceInput
}

input SourceInput @oneOf {
	text: String
	number: Int
}

type QueryRoot {
	thing(id: Int!): Thing
	things: [Thing!]!
}

type MutationRoot {
	saveThing(id: Int, input: ThingInput!): Thing!
	drop(id: Int!, all: Boolean! = false): Int!
}

directive @oneOf on INPUT_OBJECT
schema {
	query: QueryRoot
	mutation: MutationRoot
}
`

func load(t *testing.T) *Schema {
	t.Helper()
	s, err := Parse(testSDL)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestCheckAcceptsValidOperations(t *testing.T) {
	s := load(t)
	for _, op := range []string{
		`{ things { id name kind } }`,
		`query($id: Int!) { thing(id: $id) { id parts(first: 2) { id } } }`,
		`mutation($id: Int, $in: ThingInput!) { saveThing(id: $id, input: $in) { id } }`,
		`mutation { saveThing(input: { name: "a", tags: "one", kind: TWO, source: { text: "x" } }) { id } }`,
		`mutation($id: Int!) { drop(id: $id) }`,
		`{ __type(name: "Thing") { fields { name } } }`,
	} {
		if err := s.Check(op); err != nil {
			t.Errorf("%s: %v", op, err)
		}
	}
}

func TestCheckRefusesDrift(t *testing.T) {
	s := load(t)
	for op, want := range map[string]string{
		`{ things { id hostPattern } }`:                                              "no field hostPattern on Thing",
		`{ thing(id: 1) { id } things }`:                                             "type Thing needs a selection",
		`{ things { id { x } } }`:                                                    "selection on leaf type Int",
		`{ thing { id } }`:                                                           "required argument id is missing",
		`{ thing(id: 1, extra: 2) { id } }`:                                          "no argument extra",
		`mutation { saveThing(input: { tags: [] }) { id } }`:                         "required field name of input ThingInput is missing",
		`mutation { saveThing(input: { name: "a", tags: [], hp: "h" }) { id } }`:     "no field hp on input ThingInput",
		`mutation { saveThing(input: { name: "a", tags: [], kind: THREE }) { id } }`: "no value THREE in enum Kind",
		`mutation { saveThing(input: { name: "a", tags: [], source: {} }) { id } }`:  "oneOf input SourceInput takes exactly one field",
		`mutation($id: String) { drop(id: $id) }`:                                    "variable $id is String where Int! is expected",
		`mutation($id: Int) { drop(id: $id) }`:                                       "nullable variable $id",
		`mutation($id: Int!, $x: Int) { drop(id: $id) }`:                             "variable $x is declared and not used",
		`mutation { drop(id: $id) }`:                                                 "variable $id is not declared",
	} {
		err := s.Check(op)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", op, err, want)
		}
	}
}

func TestCheckVariable(t *testing.T) {
	s := load(t)
	ok := map[string]any{"name": "a", "tags": []string{"x"}, "kind": "ONE", "source": map[string]any{"number": 3}}
	if err := s.CheckVariable("ThingInput!", ok); err != nil {
		t.Fatal(err)
	}
	for want, v := range map[string]map[string]any{
		"no field hostPattern":   {"name": "a", "tags": []string{}, "hostPattern": "h"},
		"required field name":    {"tags": []string{}},
		"is not a value of enum": {"name": "a", "tags": []string{}, "kind": "THREE"},
		"where Int is expected":  {"name": "a", "tags": []string{}, "source": map[string]any{"number": 1.5}},
	} {
		err := s.CheckVariable("ThingInput!", v)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v: got %v, want %q", v, err, want)
		}
	}
	if err := s.CheckVariable("ThingInput!", nil); err == nil {
		t.Error("null accepted for a non-null input")
	}
}

func TestParseReadsTheRoots(t *testing.T) {
	s := load(t)
	if s.Query != "QueryRoot" || s.Mutation != "MutationRoot" {
		t.Fatalf("roots %s, %s", s.Query, s.Mutation)
	}
	if !s.Types["SourceInput"].OneOf || s.Types["ThingInput"].InputFields["flag"].HasDefault != true {
		t.Fatal("directives or defaults lost")
	}
}
