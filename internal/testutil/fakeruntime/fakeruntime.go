package fakeruntime

import "cli2a2a/internal/runtime"

func New() *runtime.FakeAdapter {
	return runtime.NewFakeAdapter()
}
