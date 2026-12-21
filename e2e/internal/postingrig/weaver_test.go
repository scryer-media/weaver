// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// schemaTypes reads the served schema into type -> field -> named type.
// It is enough to walk the gate's own operations: no fragments, no aliases.
func schemaTypes(t *testing.T) (map[string]map[string]string, map[string]bool) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "api", "graphql", "schema.graphql"))
	if err != nil {
		t.Fatalf("read schema: %v", err)
	}
	text := regexp.MustCompile(`(?s)""".*?"""`).ReplaceAllString(string(raw), "")
	text = regexp.MustCompile(`"[^"\n]*"`).ReplaceAllString(text, `""`)
	text = regexp.MustCompile(`#[^\n]*`).ReplaceAllString(text, "")
	text = stripParens(text)
	types := map[string]map[string]string{}
	named := map[string]bool{"String": true, "Int": true, "Float": true, "Boolean": true, "ID": true}
	block := regexp.MustCompile(`(?s)\b(type|input|interface)\s+(\w+)[^{]*\{([^}]*)\}`)
	field := regexp.MustCompile(`(\w+)\s*:\s*\[*\s*(\w+)`)
	for _, m := range block.FindAllStringSubmatch(text, -1) {
		fields := map[string]string{}
		for _, f := range field.FindAllStringSubmatch(m[3], -1) {
			fields[f[1]] = f[2]
		}
		types[m[2]] = fields
		named[m[2]] = true
	}
	for _, m := range regexp.MustCompile(`\b(scalar|enum|union)\s+(\w+)`).FindAllStringSubmatch(text, -1) {
		named[m[2]] = true
	}
	return types, named
}

func stripParens(s string) string {
	var b strings.Builder
	depth := 0
	for _, r := range s {
		switch {
		case r == '(':
			depth++
		case r == ')':
			depth--
		case depth == 0:
			b.WriteRune(r)
		}
	}
	return b.String()
}

var token = regexp.MustCompile(`[A-Za-z_]\w*|[{}()$:!\[\],]`)

// walkSelection checks each selected field against its parent type and
// answers the tokens left after the closing brace.
func walkSelection(problems *[]string, op string, types map[string]map[string]string, parent string, toks []string) []string {
	for len(toks) > 0 {
		tok := toks[0]
		toks = toks[1:]
		if tok == "}" {
			return toks
		}
		fields, ok := types[parent]
		if !ok {
			*problems = append(*problems, fmt.Sprintf("%s: type %s not in the schema", op, parent))
			return nil
		}
		child, ok := fields[tok]
		if !ok {
			*problems = append(*problems, fmt.Sprintf("%s: %s has no field %q", op, parent, tok))
		}
		if len(toks) > 0 && toks[0] == "(" {
			depth := 0
			for len(toks) > 0 {
				if toks[0] == "(" {
					depth++
				} else if toks[0] == ")" {
					depth--
				}
				toks = toks[1:]
				if depth == 0 {
					break
				}
			}
		}
		if len(toks) > 0 && toks[0] == "{" {
			toks = walkSelection(problems, op, types, child, toks[1:])
		}
	}
	return toks
}

func TestOperationsMatchTheSchema(t *testing.T) {
	types, named := schemaTypes(t)
	roots := map[string]string{"query": "QueryRoot", "mutation": "MutationRoot"}
	for name, op := range Operations() {
		toks := token.FindAllString(op, -1)
		if len(toks) < 3 || roots[toks[0]] == "" || toks[1] != name {
			t.Errorf("%s: does not start `query|mutation %s`", name, name)
			continue
		}
		root := roots[toks[0]]
		toks = toks[2:]
		if toks[0] == "(" {
			for i := 0; i < len(toks) && toks[i] != ")"; i++ {
				if toks[i] == ":" {
					j := i + 1
					for j < len(toks) && toks[j] == "[" {
						j++
					}
					if !named[toks[j]] {
						t.Errorf("%s: variable type %s not in the schema", name, toks[j])
					}
				}
			}
			for len(toks) > 0 && toks[0] != ")" {
				toks = toks[1:]
			}
			toks = toks[1:]
		}
		if len(toks) == 0 || toks[0] != "{" {
			t.Errorf("%s: no selection", name)
			continue
		}
		var problems []string
		if rest := walkSelection(&problems, name, types, root, toks[1:]); len(rest) != 0 {
			t.Errorf("%s: unbalanced selection, left %v", name, rest)
		}
		for _, p := range problems {
			t.Error(p)
		}
	}
}

func TestSchemaWalkCatchesAMissingField(t *testing.T) {
	types, _ := schemaTypes(t)
	var problems []string
	toks := token.FindAllString(`uploadJob(id: $id) { id noSuchField progress { hold { code } } } }`, -1)
	walkSelection(&problems, "probe", types, "QueryRoot", toks)
	if len(problems) != 1 || !strings.Contains(problems[0], "noSuchField") {
		t.Fatalf("problems %v", problems)
	}
}

// checkInput reports each key of v that the input type does not declare,
// walking nested objects through the field's own input type.
func checkInput(t *testing.T, types map[string]map[string]string, typ string, v map[string]any) {
	t.Helper()
	fields, ok := types[typ]
	if !ok {
		t.Errorf("input type %s not in the schema", typ)
		return
	}
	for key, value := range v {
		child, ok := fields[key]
		if !ok {
			t.Errorf("%s has no field %q", typ, key)
			continue
		}
		if nested, ok := value.(map[string]any); ok {
			checkInput(t, types, child, nested)
		}
	}
}

func TestInputsMatchTheSchema(t *testing.T) {
	types, _ := schemaTypes(t)
	job := map[string]any{"name": "n", "baseDir": "/d", "inputs": []string{"x"}, "servers": []int{1}}
	settings := baseSettings()
	for _, c := range Table() {
		for k, v := range c.Spec.settings {
			settings[k] = v
		}
	}
	job["overrides"] = settings
	checkInput(t, types, "PostingJobInput", job)
	for _, s := range (spec{routeA: true}).serverSetups(&group{proxyID: 3}) {
		checkInput(t, types, "ServerInput", serverInput(s, "u", "p"))
	}
	checkInput(t, types, "ServerInput", serverInput(serverSetup{ID: 1}, "u", "p"))
	checkInput(t, types, "ProxyProfileInput", routeProxyInput("10.0.0.250"))
	checkInput(t, types, "SubmitNzbInput", submitInput("n", []byte("x")))
}

func TestErrorCodeReadsExtensions(t *testing.T) {
	err := &apiError{Errors: []gqlError{{Message: "off", Extensions: map[string]any{"code": "POSTING_DISABLED"}}}}
	if errorCode(err) != "POSTING_DISABLED" {
		t.Fatalf("code %q", errorCode(err))
	}
	if errorCode(nil) != "" {
		t.Fatal("nil error has a code")
	}
}
