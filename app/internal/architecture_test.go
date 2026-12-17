package internal_test

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// 依存の向き（外側 → 内側）を守っているかを検査する。
func TestDependencyRule(t *testing.T) {
	const module = "github.com/RIRUa/raft_statement_display/app/internal/"
	// 各層が import してよい自モジュールの層。
	allowed := map[string][]string{
		"domain":         {"domain"},
		"usecase":        {"domain", "usecase"},
		"adapter":        {"domain", "usecase", "adapter", "gen"},
		"infrastructure": {"domain", "infrastructure"},
	}
	for layer, oks := range allowed {
		err := filepath.WalkDir(layer, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") {
				return err
			}
			f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
			if err != nil {
				return err
			}
			for _, im := range f.Imports {
				p := strings.Trim(im.Path.Value, `"`)
				rest, own := strings.CutPrefix(p, module)
				if !own {
					// 内側の 2 層は標準ライブラリだけを使う。
					if (layer == "domain" || layer == "usecase") && strings.Contains(p, ".") {
						t.Errorf("%s: %s 層が外部ライブラリ %s に依存している", path, layer, p)
					}
					continue
				}
				target, _, _ := strings.Cut(rest, "/")
				ok := false
				for _, a := range oks {
					ok = ok || a == target
				}
				if !ok {
					t.Errorf("%s: %s 層が %s 層に依存している", path, layer, target)
				}
			}
			return nil
		})
		if err != nil {
			t.Error(err)
		}
	}
}
