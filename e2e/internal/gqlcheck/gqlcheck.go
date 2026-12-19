// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Package gqlcheck checks GraphQL operations that the harness sends against
// the schema Weaver serves (api/graphql/schema.graphql), so a renamed field,
// argument, input field or enum value fails a unit test rather than a flow.
//
// It reads the SDL the server prints and checks one operation per document:
// fields on their parent type, arguments and their required ones, input
// object fields and their required ones, enum values, variable declarations
// against the arguments they feed, and selection sets on composite types
// only. CheckVariable checks a variable's JSON value against its input type.
// It is not a full GraphQL validator: fragment definitions, directives on
// operations and overlapping-field rules are out of its scope.
package gqlcheck

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
)

// TypeRef is a type as written: a named type, wrapped in lists and non-null
// markers.
type TypeRef struct {
	Name    string
	NonNull bool
	Elem    *TypeRef // set for a list
}

func (t TypeRef) named() string {
	if t.Elem != nil {
		return t.Elem.named()
	}
	return t.Name
}

func (t TypeRef) String() string {
	s := t.Name
	if t.Elem != nil {
		s = "[" + t.Elem.String() + "]"
	}
	if t.NonNull {
		s += "!"
	}
	return s
}

// Arg is an argument or an input field.
type Arg struct {
	Type       TypeRef
	HasDefault bool
}

// Field is a field of an object or interface type.
type Field struct {
	Type TypeRef
	Args map[string]Arg
}

// Type is a named type of the schema.
type Type struct {
	Kind        string // type, interface, input, enum, union, scalar
	Fields      map[string]*Field
	InputFields map[string]Arg
	Values      map[string]bool
	OneOf       bool
}

// Schema is the part of a schema the checks read.
type Schema struct {
	Query, Mutation string
	Types           map[string]*Type
}

var builtinScalars = []string{"Int", "Float", "String", "Boolean", "ID"}

// Load reads and parses an SDL file.
func Load(path string) (*Schema, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(string(raw))
}

// Parse parses SDL.
func Parse(src string) (*Schema, error) {
	p := &parser{lex: newLexer(src)}
	s := &Schema{Query: "Query", Mutation: "Mutation", Types: map[string]*Type{}}
	for _, name := range builtinScalars {
		s.Types[name] = &Type{Kind: "scalar"}
	}
	if err := p.schema(s); err != nil {
		return nil, err
	}
	return s, nil
}

// ---- lexer ----------------------------------------------------------------

type tokKind int

const (
	tEOF tokKind = iota
	tName
	tPunct
	tString
	tNumber
)

type token struct {
	kind tokKind
	text string
	pos  int
}

type lexer struct {
	src  string
	pos  int
	toks []token
	err  error
}

func newLexer(src string) *lexer {
	l := &lexer{src: src}
	l.run()
	return l
}

func (l *lexer) run() {
	s := l.src
	i := 0
	for i < len(s) {
		c := s[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == ',' || c == 0xEF || c == 0xBB || c == 0xBF:
			i++
		case c == '#':
			for i < len(s) && s[i] != '\n' {
				i++
			}
		case c == '"':
			start := i
			if strings.HasPrefix(s[i:], `"""`) {
				i += 3
				for {
					if i >= len(s) {
						l.err = fmt.Errorf("unterminated block string at %d", start)
						return
					}
					if strings.HasPrefix(s[i:], `\"""`) {
						i += 4
						continue
					}
					if strings.HasPrefix(s[i:], `"""`) {
						i += 3
						break
					}
					i++
				}
			} else {
				i++
				for {
					if i >= len(s) || s[i] == '\n' {
						l.err = fmt.Errorf("unterminated string at %d", start)
						return
					}
					if s[i] == '\\' {
						i += 2
						continue
					}
					if s[i] == '"' {
						i++
						break
					}
					i++
				}
			}
			l.toks = append(l.toks, token{tString, s[start:i], start})
		case c == '.' && strings.HasPrefix(s[i:], "..."):
			l.toks = append(l.toks, token{tPunct, "...", i})
			i += 3
		case strings.ContainsRune("{}()[]:!$=@|&", rune(c)):
			l.toks = append(l.toks, token{tPunct, string(c), i})
			i++
		case c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z':
			start := i
			for i < len(s) && (s[i] == '_' || s[i] >= 'a' && s[i] <= 'z' || s[i] >= 'A' && s[i] <= 'Z' || s[i] >= '0' && s[i] <= '9') {
				i++
			}
			l.toks = append(l.toks, token{tName, s[start:i], start})
		case c == '-' || c >= '0' && c <= '9':
			start := i
			i++
			for i < len(s) && strings.ContainsRune("0123456789.eE+-", rune(s[i])) {
				i++
			}
			l.toks = append(l.toks, token{tNumber, s[start:i], start})
		default:
			l.err = fmt.Errorf("unexpected %q at %d", c, i)
			return
		}
	}
	l.toks = append(l.toks, token{tEOF, "", len(s)})
}

// ---- parser ---------------------------------------------------------------

type parser struct {
	lex *lexer
	i   int
}

func (p *parser) peek() token { return p.lex.toks[p.i] }

func (p *parser) next() token {
	t := p.lex.toks[p.i]
	if t.kind != tEOF {
		p.i++
	}
	return t
}

func (p *parser) is(text string) bool {
	t := p.peek()
	return (t.kind == tPunct || t.kind == tName) && t.text == text
}

func (p *parser) accept(text string) bool {
	if p.is(text) {
		p.next()
		return true
	}
	return false
}

func (p *parser) expect(text string) error {
	if !p.accept(text) {
		t := p.peek()
		return fmt.Errorf("want %q at %d, got %q", text, t.pos, t.text)
	}
	return nil
}

func (p *parser) name() (string, error) {
	t := p.next()
	if t.kind != tName {
		return "", fmt.Errorf("want a name at %d, got %q", t.pos, t.text)
	}
	return t.text, nil
}

func (p *parser) description() {
	if p.peek().kind == tString {
		p.next()
	}
}

func (p *parser) typeRef() (TypeRef, error) {
	var t TypeRef
	if p.accept("[") {
		elem, err := p.typeRef()
		if err != nil {
			return t, err
		}
		if err := p.expect("]"); err != nil {
			return t, err
		}
		t.Elem = &elem
	} else {
		name, err := p.name()
		if err != nil {
			return t, err
		}
		t.Name = name
	}
	t.NonNull = p.accept("!")
	return t, nil
}

// directives parses directives and reports their names.
func (p *parser) directives() ([]string, error) {
	var names []string
	for p.accept("@") {
		name, err := p.name()
		if err != nil {
			return nil, err
		}
		names = append(names, name)
		if p.is("(") {
			if _, err := p.arguments(); err != nil {
				return nil, err
			}
		}
	}
	return names, nil
}

// value is a GraphQL value as written.
type value struct {
	kind   string // var, object, list, string, number, bool, null, enum
	text   string
	fields map[string]value
	order  []string
	items  []value
}

func (p *parser) value() (value, error) {
	t := p.peek()
	switch {
	case p.accept("$"):
		name, err := p.name()
		return value{kind: "var", text: name}, err
	case p.accept("{"):
		v := value{kind: "object", fields: map[string]value{}}
		for !p.accept("}") {
			name, err := p.name()
			if err != nil {
				return v, err
			}
			if err := p.expect(":"); err != nil {
				return v, err
			}
			item, err := p.value()
			if err != nil {
				return v, err
			}
			v.fields[name] = item
			v.order = append(v.order, name)
		}
		return v, nil
	case p.accept("["):
		v := value{kind: "list"}
		for !p.accept("]") {
			item, err := p.value()
			if err != nil {
				return v, err
			}
			v.items = append(v.items, item)
		}
		return v, nil
	case t.kind == tString:
		p.next()
		return value{kind: "string", text: t.text}, nil
	case t.kind == tNumber:
		p.next()
		return value{kind: "number", text: t.text}, nil
	case t.kind == tName:
		p.next()
		switch t.text {
		case "true", "false":
			return value{kind: "bool", text: t.text}, nil
		case "null":
			return value{kind: "null"}, nil
		}
		return value{kind: "enum", text: t.text}, nil
	}
	return value{}, fmt.Errorf("want a value at %d, got %q", t.pos, t.text)
}

type argument struct {
	name string
	val  value
}

func (p *parser) arguments() ([]argument, error) {
	if err := p.expect("("); err != nil {
		return nil, err
	}
	var args []argument
	for !p.accept(")") {
		name, err := p.name()
		if err != nil {
			return nil, err
		}
		if err := p.expect(":"); err != nil {
			return nil, err
		}
		v, err := p.value()
		if err != nil {
			return nil, err
		}
		args = append(args, argument{name, v})
	}
	return args, nil
}

func (p *parser) argDefs() (map[string]Arg, error) {
	args := map[string]Arg{}
	if err := p.expect("("); err != nil {
		return nil, err
	}
	for !p.accept(")") {
		p.description()
		name, err := p.name()
		if err != nil {
			return nil, err
		}
		if err := p.expect(":"); err != nil {
			return nil, err
		}
		t, err := p.typeRef()
		if err != nil {
			return nil, err
		}
		a := Arg{Type: t}
		if p.accept("=") {
			if _, err := p.value(); err != nil {
				return nil, err
			}
			a.HasDefault = true
		}
		if _, err := p.directives(); err != nil {
			return nil, err
		}
		args[name] = a
	}
	return args, nil
}

func (p *parser) schema(s *Schema) error {
	if p.lex.err != nil {
		return p.lex.err
	}
	for p.peek().kind != tEOF {
		p.description()
		keyword, err := p.name()
		if err != nil {
			return err
		}
		switch keyword {
		case "type", "interface", "input":
			if err := p.objectType(s, keyword); err != nil {
				return err
			}
		case "enum":
			name, err := p.name()
			if err != nil {
				return err
			}
			if _, err := p.directives(); err != nil {
				return err
			}
			t := &Type{Kind: "enum", Values: map[string]bool{}}
			if err := p.expect("{"); err != nil {
				return err
			}
			for !p.accept("}") {
				p.description()
				v, err := p.name()
				if err != nil {
					return err
				}
				if _, err := p.directives(); err != nil {
					return err
				}
				t.Values[v] = true
			}
			s.Types[name] = t
		case "union":
			name, err := p.name()
			if err != nil {
				return err
			}
			if _, err := p.directives(); err != nil {
				return err
			}
			if err := p.expect("="); err != nil {
				return err
			}
			p.accept("|")
			for {
				if _, err := p.name(); err != nil {
					return err
				}
				if !p.accept("|") {
					break
				}
			}
			s.Types[name] = &Type{Kind: "union"}
		case "scalar":
			name, err := p.name()
			if err != nil {
				return err
			}
			if _, err := p.directives(); err != nil {
				return err
			}
			s.Types[name] = &Type{Kind: "scalar"}
		case "directive":
			if err := p.expect("@"); err != nil {
				return err
			}
			if _, err := p.name(); err != nil {
				return err
			}
			if p.is("(") {
				if _, err := p.argDefs(); err != nil {
					return err
				}
			}
			p.accept("repeatable")
			if err := p.expect("on"); err != nil {
				return err
			}
			p.accept("|")
			for {
				if _, err := p.name(); err != nil {
					return err
				}
				if !p.accept("|") {
					break
				}
			}
		case "schema":
			if err := p.expect("{"); err != nil {
				return err
			}
			for !p.accept("}") {
				op, err := p.name()
				if err != nil {
					return err
				}
				if err := p.expect(":"); err != nil {
					return err
				}
				root, err := p.name()
				if err != nil {
					return err
				}
				switch op {
				case "query":
					s.Query = root
				case "mutation":
					s.Mutation = root
				}
			}
		default:
			return fmt.Errorf("unsupported definition %q", keyword)
		}
	}
	return nil
}

func (p *parser) objectType(s *Schema, keyword string) error {
	name, err := p.name()
	if err != nil {
		return err
	}
	if p.accept("implements") {
		p.accept("&")
		for p.peek().kind == tName && !p.is("{") {
			if _, err := p.name(); err != nil {
				return err
			}
			if !p.accept("&") {
				break
			}
		}
	}
	dirs, err := p.directives()
	if err != nil {
		return err
	}
	t := &Type{Kind: keyword, OneOf: slices.Contains(dirs, "oneOf")}
	if keyword == "input" {
		t.InputFields = map[string]Arg{}
	} else {
		t.Fields = map[string]*Field{}
	}
	s.Types[name] = t
	if !p.accept("{") {
		return nil
	}
	for !p.accept("}") {
		p.description()
		fieldName, err := p.name()
		if err != nil {
			return err
		}
		var args map[string]Arg
		if p.is("(") {
			if args, err = p.argDefs(); err != nil {
				return err
			}
		}
		if err := p.expect(":"); err != nil {
			return err
		}
		ref, err := p.typeRef()
		if err != nil {
			return err
		}
		hasDefault := false
		if p.accept("=") {
			if _, err := p.value(); err != nil {
				return err
			}
			hasDefault = true
		}
		if _, err := p.directives(); err != nil {
			return err
		}
		if keyword == "input" {
			t.InputFields[fieldName] = Arg{Type: ref, HasDefault: hasDefault}
		} else {
			t.Fields[fieldName] = &Field{Type: ref, Args: args}
		}
	}
	return nil
}

// ---- operation checks -----------------------------------------------------

type checker struct {
	s        *Schema
	vars     map[string]Arg
	usedVars map[string]bool
	errs     []error
}

func (c *checker) fail(path, format string, args ...any) {
	c.errs = append(c.errs, fmt.Errorf("%s: %s", path, fmt.Sprintf(format, args...)))
}

// Check checks one operation (a query or mutation, optionally anonymous or
// in shorthand) against the schema.
func (s *Schema) Check(op string) error {
	p := &parser{lex: newLexer(op)}
	if p.lex.err != nil {
		return p.lex.err
	}
	c := &checker{s: s, vars: map[string]Arg{}, usedVars: map[string]bool{}}
	root := s.Query
	path := "query"
	if p.is("query") || p.is("mutation") {
		kind := p.next().text
		if kind == "mutation" {
			root, path = s.Mutation, "mutation"
		}
		if p.peek().kind == tName {
			p.next()
		}
		if p.accept("(") {
			for !p.accept(")") {
				if err := p.expect("$"); err != nil {
					return err
				}
				name, err := p.name()
				if err != nil {
					return err
				}
				if err := p.expect(":"); err != nil {
					return err
				}
				ref, err := p.typeRef()
				if err != nil {
					return err
				}
				a := Arg{Type: ref}
				if p.accept("=") {
					if _, err := p.value(); err != nil {
						return err
					}
					a.HasDefault = true
				}
				t := s.Types[ref.named()]
				if t == nil {
					c.fail(path, "variable $%s has unknown type %s", name, ref.named())
				} else if t.Kind != "scalar" && t.Kind != "enum" && t.Kind != "input" {
					c.fail(path, "variable $%s has output type %s", name, ref.named())
				}
				c.vars[name] = a
			}
		}
		if _, err := p.directives(); err != nil {
			return err
		}
	}
	if err := c.selectionSet(p, root, path); err != nil {
		return err
	}
	if p.peek().kind != tEOF {
		return fmt.Errorf("text after the operation at %d: %q", p.peek().pos, p.peek().text)
	}
	for name := range c.vars {
		if !c.usedVars[name] {
			c.fail(path, "variable $%s is declared and not used", name)
		}
	}
	return errors.Join(c.errs...)
}

func (c *checker) selectionSet(p *parser, typeName, path string) error {
	if err := p.expect("{"); err != nil {
		return err
	}
	parent := c.s.Types[typeName]
	for !p.accept("}") {
		if p.accept("...") {
			if err := p.expect("on"); err != nil {
				return fmt.Errorf("%s: fragment spreads are not supported: %w", path, err)
			}
			on, err := p.name()
			if err != nil {
				return err
			}
			if c.s.Types[on] == nil {
				c.fail(path, "inline fragment on unknown type %s", on)
			}
			if _, err := p.directives(); err != nil {
				return err
			}
			if err := c.selectionSet(p, on, path+"(on "+on+")"); err != nil {
				return err
			}
			continue
		}
		name, err := p.name()
		if err != nil {
			return err
		}
		if p.accept(":") {
			if name, err = p.name(); err != nil {
				return err
			}
		}
		var args []argument
		if p.is("(") {
			if args, err = p.arguments(); err != nil {
				return err
			}
		}
		if _, err := p.directives(); err != nil {
			return err
		}
		fieldPath := path + "." + name
		if strings.HasPrefix(name, "__") {
			// Introspection: not in the printed schema; skip its subtree.
			for _, a := range args {
				c.markVars(a.val)
			}
			if p.is("{") {
				if err := skipSelection(p); err != nil {
					return err
				}
			}
			continue
		}
		var field *Field
		if parent != nil && parent.Fields != nil {
			field = parent.Fields[name]
		}
		if field == nil {
			c.fail(fieldPath, "no field %s on %s", name, typeName)
			for _, a := range args {
				c.markVars(a.val)
			}
			if p.is("{") {
				if err := skipSelection(p); err != nil {
					return err
				}
			}
			continue
		}
		given := map[string]bool{}
		for _, a := range args {
			given[a.name] = true
			def, ok := field.Args[a.name]
			if !ok {
				c.fail(fieldPath, "no argument %s", a.name)
				c.markVars(a.val)
				continue
			}
			c.checkValue(a.val, def.Type, fieldPath+"("+a.name+")")
		}
		for argName, def := range field.Args {
			if def.Type.NonNull && !def.HasDefault && !given[argName] {
				c.fail(fieldPath, "required argument %s is missing", argName)
			}
		}
		target := c.s.Types[field.Type.named()]
		composite := target != nil && (target.Kind == "type" || target.Kind == "interface" || target.Kind == "union")
		if p.is("{") {
			if !composite {
				c.fail(fieldPath, "selection on leaf type %s", field.Type.named())
				if err := skipSelection(p); err != nil {
					return err
				}
				continue
			}
			if err := c.selectionSet(p, field.Type.named(), fieldPath); err != nil {
				return err
			}
		} else if composite {
			c.fail(fieldPath, "type %s needs a selection", field.Type.named())
		}
	}
	return nil
}

func skipSelection(p *parser) error {
	depth := 0
	for {
		t := p.next()
		if t.kind == tEOF {
			return errors.New("unterminated selection")
		}
		if t.kind == tPunct && t.text == "{" {
			depth++
		}
		if t.kind == tPunct && t.text == "}" {
			depth--
			if depth == 0 {
				return nil
			}
		}
	}
}

func (c *checker) markVars(v value) {
	switch v.kind {
	case "var":
		c.usedVars[v.text] = true
	case "object":
		for _, f := range v.fields {
			c.markVars(f)
		}
	case "list":
		for _, item := range v.items {
			c.markVars(item)
		}
	}
}

// checkValue checks v where a value of type want is expected.
func (c *checker) checkValue(v value, want TypeRef, path string) {
	switch v.kind {
	case "var":
		c.usedVars[v.text] = true
		decl, ok := c.vars[v.text]
		if !ok {
			c.fail(path, "variable $%s is not declared", v.text)
			return
		}
		if !sameShape(decl.Type, want) {
			c.fail(path, "variable $%s is %s where %s is expected", v.text, decl.Type, want)
		} else if want.NonNull && !decl.Type.NonNull && !decl.HasDefault {
			c.fail(path, "nullable variable $%s where %s is expected", v.text, want)
		}
		return
	case "null":
		if want.NonNull {
			c.fail(path, "null where %s is expected", want)
		}
		return
	}
	if want.Elem != nil {
		if v.kind == "list" {
			for _, item := range v.items {
				c.checkValue(item, *want.Elem, path+"[]")
			}
			return
		}
		// A single value is coerced to a one-item list.
		c.checkValue(v, *want.Elem, path)
		return
	}
	t := c.s.Types[want.Name]
	if t == nil {
		c.fail(path, "unknown type %s", want.Name)
		return
	}
	switch t.Kind {
	case "input":
		if v.kind != "object" {
			c.fail(path, "%s value where input %s is expected", v.kind, want.Name)
			return
		}
		for _, name := range v.order {
			def, ok := t.InputFields[name]
			if !ok {
				c.fail(path, "no field %s on input %s", name, want.Name)
				c.markVars(v.fields[name])
				continue
			}
			c.checkValue(v.fields[name], def.Type, path+"."+name)
		}
		if t.OneOf {
			if len(v.order) != 1 {
				c.fail(path, "oneOf input %s takes exactly one field, got %d", want.Name, len(v.order))
			}
			return
		}
		for name, def := range t.InputFields {
			if _, ok := v.fields[name]; !ok && def.Type.NonNull && !def.HasDefault {
				c.fail(path, "required field %s of input %s is missing", name, want.Name)
			}
		}
	case "enum":
		if v.kind != "enum" {
			c.fail(path, "%s value where enum %s is expected", v.kind, want.Name)
			return
		}
		if !t.Values[v.text] {
			c.fail(path, "no value %s in enum %s", v.text, want.Name)
		}
	case "scalar":
		ok := true
		switch want.Name {
		case "Int":
			ok = v.kind == "number" && !strings.ContainsAny(v.text, ".eE")
		case "Float":
			ok = v.kind == "number"
		case "String":
			ok = v.kind == "string"
		case "Boolean":
			ok = v.kind == "bool"
		case "ID":
			ok = v.kind == "string" || v.kind == "number"
		default:
			ok = v.kind != "object" && v.kind != "list" && v.kind != "enum"
		}
		if !ok {
			c.fail(path, "%s value %s where %s is expected", v.kind, v.text, want.Name)
		}
	default:
		c.fail(path, "argument of output type %s", want.Name)
	}
}

// CheckVariable checks a variable's value, as it is sent in JSON, against
// a type as written in an operation (for example "TrackerRuleInput!").
func (s *Schema) CheckVariable(typ string, v any) error {
	p := &parser{lex: newLexer(typ)}
	if p.lex.err != nil {
		return p.lex.err
	}
	ref, err := p.typeRef()
	if err != nil {
		return err
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return err
	}
	c := &checker{s: s}
	c.checkJSON(decoded, ref, "$"+typ)
	return errors.Join(c.errs...)
}

func (c *checker) checkJSON(v any, want TypeRef, path string) {
	if v == nil {
		if want.NonNull {
			c.fail(path, "null where %s is expected", want)
		}
		return
	}
	if want.Elem != nil {
		list, ok := v.([]any)
		if !ok {
			c.checkJSON(v, *want.Elem, path)
			return
		}
		for _, item := range list {
			c.checkJSON(item, *want.Elem, path+"[]")
		}
		return
	}
	t := c.s.Types[want.Name]
	if t == nil {
		c.fail(path, "unknown type %s", want.Name)
		return
	}
	switch t.Kind {
	case "input":
		obj, ok := v.(map[string]any)
		if !ok {
			c.fail(path, "%T where input %s is expected", v, want.Name)
			return
		}
		names := make([]string, 0, len(obj))
		for name := range obj {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names {
			def, ok := t.InputFields[name]
			if !ok {
				c.fail(path, "no field %s on input %s", name, want.Name)
				continue
			}
			c.checkJSON(obj[name], def.Type, path+"."+name)
		}
		if t.OneOf {
			if len(obj) != 1 {
				c.fail(path, "oneOf input %s takes exactly one field, got %d", want.Name, len(obj))
			}
			return
		}
		for name, def := range t.InputFields {
			if _, ok := obj[name]; !ok && def.Type.NonNull && !def.HasDefault {
				c.fail(path, "required field %s of input %s is missing", name, want.Name)
			}
		}
	case "enum":
		text, ok := v.(string)
		if !ok || !t.Values[text] {
			c.fail(path, "%v is not a value of enum %s", v, want.Name)
		}
	case "scalar":
		ok := true
		switch want.Name {
		case "Int":
			f, isNum := v.(float64)
			ok = isNum && f == float64(int64(f))
		case "Float":
			_, ok = v.(float64)
		case "String", "ID":
			_, ok = v.(string)
		case "Boolean":
			_, ok = v.(bool)
		}
		if !ok {
			c.fail(path, "%v where %s is expected", v, want.Name)
		}
	default:
		c.fail(path, "variable of output type %s", want.Name)
	}
}

// sameShape compares two types ignoring the outer non-null marker of the
// variable side, which checkValue judges separately.
func sameShape(variable, want TypeRef) bool {
	if (variable.Elem == nil) != (want.Elem == nil) {
		return false
	}
	if variable.Elem != nil {
		if want.Elem.NonNull && !variable.Elem.NonNull {
			return false
		}
		return sameShape(*variable.Elem, *want.Elem)
	}
	return variable.Name == want.Name
}
