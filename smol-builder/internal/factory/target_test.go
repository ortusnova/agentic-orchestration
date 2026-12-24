package factory

import (
	"context"
	"errors"
	"testing"
)

type stubTarget struct {
	name string
}

func (s stubTarget) Name() string                              { return s.name }
func (s stubTarget) Detect(func(string) (string, error)) error { return nil }
func (s stubTarget) Package(context.Context, PackageRequest) (*PackageResult, error) {
	return &PackageResult{TargetName: s.name}, nil
}

func TestRegistryAndValidate(t *testing.T) {
	reg := NewRegistry()
	if err := reg.Register(stubTarget{name: "smolvm"}); err != nil {
		t.Fatalf("register smolvm: %v", err)
	}
	if err := reg.Register(stubTarget{name: "oci-archive"}); err != nil {
		t.Fatalf("register oci-archive: %v", err)
	}
	if _, err := reg.Get("SMOLVM"); err != nil {
		t.Fatalf("Get(SMOLVM): %v", err)
	}
	if _, err := reg.Get("unknown"); !errors.Is(err, ErrUnknownTarget) {
		t.Fatalf("expected ErrUnknownTarget, got %v", err)
	}
	if len(reg.Names()) != 2 {
		t.Fatalf("Names = %v, want 2", reg.Names())
	}

	if err := (PackageRequest{ImageTag: "t", ArchivePath: "/tmp/a.tar", OutputPath: "/tmp/out"}).Validate(); err != nil {
		t.Fatalf("valid PackageRequest rejected: %v", err)
	}
	if err := (PackageRequest{}).Validate(); err == nil {
		t.Fatal("empty PackageRequest should fail closed")
	}
}
