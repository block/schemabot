package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
)

// nameSet holds what the Go files of one package name declare. Keys of names
// are "Name" for a top-level declaration and "Type.Member" for a method,
// field, or interface method. A type that embeds another type also gets
// "Type.*", because it promotes members this index cannot see.
type nameSet struct {
	names map[string]bool
	types map[string]bool
}

// goIndex maps a package name to the names declared by every package of that
// name in the module.
type goIndex map[string]*nameSet

// buildGoIndex parses the Go files among files, which are slash paths under
// root. Test files count toward their package, because docs name tests too.
func buildGoIndex(root string, files []string) (goIndex, error) {
	idx := goIndex{}
	fset := token.NewFileSet()
	for _, rel := range files {
		if !strings.HasSuffix(rel, ".go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(root, filepath.FromSlash(rel)), nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		pkg := strings.TrimSuffix(file.Name.Name, "_test")
		if idx[pkg] == nil {
			idx[pkg] = &nameSet{names: map[string]bool{}, types: map[string]bool{}}
		}
		idx[pkg].addFile(file)
	}
	return idx, nil
}

func (s *nameSet) addFile(file *ast.File) {
	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			s.addFunc(d)
		case *ast.GenDecl:
			for _, spec := range d.Specs {
				s.addSpec(spec)
			}
		}
	}
}

func (s *nameSet) addFunc(d *ast.FuncDecl) {
	if d.Recv == nil || len(d.Recv.List) == 0 {
		s.names[d.Name.Name] = true
		return
	}
	s.names[typeName(d.Recv.List[0].Type)+"."+d.Name.Name] = true
}

func (s *nameSet) addSpec(spec ast.Spec) {
	switch sp := spec.(type) {
	case *ast.ValueSpec:
		for _, n := range sp.Names {
			s.names[n.Name] = true
		}
	case *ast.TypeSpec:
		s.names[sp.Name.Name] = true
		s.types[sp.Name.Name] = true
		switch t := sp.Type.(type) {
		case *ast.StructType:
			s.addFields(sp.Name.Name, t.Fields)
		case *ast.InterfaceType:
			s.addFields(sp.Name.Name, t.Methods)
		}
	}
}

// addFields records the named members of a struct or interface. An unnamed
// member embeds another type.
func (s *nameSet) addFields(typ string, fields *ast.FieldList) {
	for _, f := range fields.List {
		if len(f.Names) == 0 {
			s.names[typ+".*"] = true
		}
		for _, n := range f.Names {
			s.names[typ+"."+n.Name] = true
		}
	}
}

// typeName unwraps pointers and generic instantiations to the bare type name.
func typeName(expr ast.Expr) string {
	switch t := expr.(type) {
	case *ast.StarExpr:
		return typeName(t.X)
	case *ast.IndexExpr:
		return typeName(t.X)
	case *ast.IndexListExpr:
		return typeName(t.X)
	case *ast.Ident:
		return t.Name
	}
	return ""
}
