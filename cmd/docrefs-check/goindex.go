package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path"
	"path/filepath"
	"regexp"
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
// A file that does not parse, such as a template with a .go extension, is
// left out and returned in skipped, so one bad file does not hide every doc
// finding.
//
// A package name the module shares with a package it imports from outside,
// such as grpc, is left out: a doc's grpc.NewServer means
// google.golang.org/grpc, and this index cannot see that package's names.
func buildGoIndex(root string, files []string) (idx goIndex, skipped []error) {
	idx = goIndex{}
	external := readExternalImports(root)
	fset := token.NewFileSet()
	for _, rel := range files {
		if !strings.HasSuffix(rel, ".go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(root, filepath.FromSlash(rel)), nil, parser.SkipObjectResolution)
		if err != nil {
			skipped = append(skipped, err)
			continue
		}
		pkg := strings.TrimSuffix(file.Name.Name, "_test")
		if idx[pkg] == nil {
			idx[pkg] = &nameSet{names: map[string]bool{}, types: map[string]bool{}}
		}
		idx[pkg].addFile(file)
		external.add(file)
	}
	external.prune(idx)
	return idx, skipped
}

var (
	majorVersionElem = regexp.MustCompile(`^v[0-9]+$`)
	gopkgVersion     = regexp.MustCompile(`\.v[0-9]+$`)
	moduleLine       = regexp.MustCompile(`(?m)^module\s+(\S+)`)
)

// externalImports collects the default package name of each import from
// outside the module.
type externalImports struct {
	module string // empty when the tree has no go.mod
	names  map[string]bool
}

// readExternalImports starts a collection for the module in root's go.mod. A
// tree with no go.mod has no module, so every import counts as external.
func readExternalImports(root string) *externalImports {
	data, _ := os.ReadFile(filepath.Join(root, "go.mod"))
	e := &externalImports{names: map[string]bool{}}
	if m := moduleLine.FindSubmatch(data); m != nil {
		e.module = string(m[1])
	}
	return e
}

// add records the names of each of file's imports from outside the module:
// the default name and, for an aliased import, the alias.
func (e *externalImports) add(file *ast.File) {
	for _, imp := range file.Imports {
		importPath := strings.Trim(imp.Path.Value, `"`)
		if e.module != "" && strings.HasPrefix(importPath+"/", e.module+"/") {
			continue
		}
		e.names[importName(importPath)] = true
		if imp.Name != nil { // a blank or dot import's name matches no package
			e.names[imp.Name.Name] = true
		}
	}
}

// importName is the package name an import gets by default: the last path
// element, or the one before a /vN suffix, without a gopkg.in .vN suffix, a
// go- prefix or -go suffix, or dashes.
func importName(importPath string) string {
	dir, name := path.Split(importPath)
	if majorVersionElem.MatchString(name) {
		name = path.Base(dir)
	}
	name = strings.TrimSuffix(strings.TrimPrefix(gopkgVersion.ReplaceAllString(name, ""), "go-"), "-go")
	return strings.ReplaceAll(name, "-", "")
}

// prune drops from idx every package name an external import also uses.
func (e *externalImports) prune(idx goIndex) {
	for name := range e.names {
		delete(idx, name)
	}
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
		if borrowsMembers(sp) {
			s.names[sp.Name.Name+".*"] = true
		}
	}
}

// borrowsMembers reports whether a type's members come from a type this index
// does not follow: an alias such as `type Storage = sqlstore.Storage`, or a
// type defined from another named type. Like an embedded type, its members are
// not checked.
func borrowsMembers(sp *ast.TypeSpec) bool {
	if sp.Assign.IsValid() {
		return true
	}
	switch t := sp.Type.(type) {
	case *ast.SelectorExpr:
		return true
	case *ast.Ident:
		return types.Universe.Lookup(t.Name) == nil
	}
	return false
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
