// Package proto loads protobuf schemas and decodes messages for inspection
// and rewrite.set. It does not sit on the byte-forwarding path: callers
// keep the original payload unless ApplySet returns a new one.
package proto

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/bufbuild/protocompile"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/SussyaPusya/wirecut/internal/proxy"
)

// Sources are the schema files supplied at startup.
// DescriptorSets are FileDescriptorSet files. ProtoFiles are .proto files
// or directories. ProtoPaths are import roots for those files.
type Sources struct {
	DescriptorSets []string
	ProtoFiles     []string
	ProtoPaths     []string
}

// Registry maps a full gRPC method to its request and response messages.
// It is immutable after Load returns.
type Registry struct {
	methods map[string]methodDesc
}

type methodDesc struct {
	in  protoreflect.MessageDescriptor
	out protoreflect.MessageDescriptor
}

// Load compiles descriptor sets and .proto files once.
// An empty Sources value is an empty registry, not an error.
func Load(ctx context.Context, src Sources) (*Registry, error) {
	reg := &Registry{methods: map[string]methodDesc{}}
	if err := reg.loadDescriptorSets(src.DescriptorSets); err != nil {
		return nil, err
	}
	if err := reg.loadProto(ctx, src.ProtoFiles, src.ProtoPaths); err != nil {
		return nil, err
	}
	return reg, nil
}

// Empty reports whether no method was loaded.
func (r *Registry) Empty() bool {
	return r == nil || len(r.methods) == 0
}

// Message returns the request or response descriptor for a full method
// such as /demo.v1.Events/Watch.
func (r *Registry) Message(fullMethod string, dir proxy.Direction) (protoreflect.MessageDescriptor, bool) {
	if r == nil {
		return nil, false
	}
	m, ok := r.methods[fullMethod]
	if !ok {
		return nil, false
	}
	if dir == proxy.ClientToUpstream {
		return m.in, m.in != nil
	}
	return m.out, m.out != nil
}

func (r *Registry) loadDescriptorSets(paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	var all []*descriptorpb.FileDescriptorProto
	seen := map[string]struct{}{}
	for _, path := range paths {
		b, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("descriptor set %s: %w", path, err)
		}
		var set descriptorpb.FileDescriptorSet
		if err := proto.Unmarshal(b, &set); err != nil {
			return fmt.Errorf("descriptor set %s: %w", path, err)
		}
		if len(set.File) == 0 {
			return fmt.Errorf("descriptor set %s: empty FileDescriptorSet", path)
		}
		for _, fd := range set.File {
			name := fd.GetName()
			if _, ok := seen[name]; ok {
				continue
			}
			seen[name] = struct{}{}
			all = append(all, fd)
		}
	}
	files, err := protodesc.NewFiles(&descriptorpb.FileDescriptorSet{File: all})
	if err != nil {
		return fmt.Errorf("descriptor set: %w", err)
	}
	indexFiles(files, r.methods)
	return nil
}

func (r *Registry) loadProto(ctx context.Context, files, importPaths []string) error {
	if len(files) == 0 {
		return nil
	}
	names, roots, err := collectProto(files, importPaths)
	if err != nil {
		return err
	}
	compiler := protocompile.Compiler{
		Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{
			ImportPaths: roots,
		}),
	}
	linked, err := compiler.Compile(ctx, names...)
	if err != nil {
		return fmt.Errorf("proto: %w", err)
	}
	for _, fd := range linked {
		indexFile(fd, r.methods)
	}
	return nil
}

func collectProto(files, importPaths []string) (names, roots []string, err error) {
	seenRoot := map[string]struct{}{}
	addRoot := func(p string) {
		if p == "" {
			return
		}
		if _, ok := seenRoot[p]; ok {
			return
		}
		seenRoot[p] = struct{}{}
		roots = append(roots, p)
	}
	for _, p := range importPaths {
		addRoot(p)
	}
	seenName := map[string]struct{}{}
	addName := func(name string) error {
		name = filepath.ToSlash(name)
		if _, ok := seenName[name]; ok {
			return fmt.Errorf("proto: duplicate file name %s", name)
		}
		seenName[name] = struct{}{}
		names = append(names, name)
		return nil
	}
	for _, path := range files {
		info, err := os.Stat(path)
		if err != nil {
			return nil, nil, fmt.Errorf("proto %s: %w", path, err)
		}
		if !info.IsDir() {
			addRoot(filepath.Dir(path))
			if err := addName(filepath.Base(path)); err != nil {
				return nil, nil, err
			}
			continue
		}
		addRoot(path)
		found := 0
		walkErr := filepath.WalkDir(path, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(d.Name(), ".proto") {
				return nil
			}
			rel, err := filepath.Rel(path, p)
			if err != nil {
				return err
			}
			found++
			return addName(rel)
		})
		if walkErr != nil {
			return nil, nil, fmt.Errorf("proto %s: %w", path, walkErr)
		}
		if found == 0 {
			return nil, nil, fmt.Errorf("proto %s: no .proto files", path)
		}
	}
	if len(names) == 0 {
		return nil, nil, fmt.Errorf("proto: no files")
	}
	return names, roots, nil
}

func indexFiles(files fileRanger, dst map[string]methodDesc) {
	if files == nil {
		return
	}
	files.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		indexFile(fd, dst)
		return true
	})
}

func indexFile(fd protoreflect.FileDescriptor, dst map[string]methodDesc) {
	if fd == nil {
		return
	}
	svcs := fd.Services()
	for i := 0; i < svcs.Len(); i++ {
		svc := svcs.Get(i)
		methods := svc.Methods()
		for j := 0; j < methods.Len(); j++ {
			m := methods.Get(j)
			name := "/" + string(svc.FullName()) + "/" + string(m.Name())
			if _, ok := dst[name]; ok {
				continue
			}
			dst[name] = methodDesc{in: m.Input(), out: m.Output()}
		}
	}
}
