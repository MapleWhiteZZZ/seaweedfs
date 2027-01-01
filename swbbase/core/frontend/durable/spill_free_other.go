//go:build !linux

package durable

import "errors"

// spillFree is nil off Linux: the COW spill cap is the configured one.
func spillFree(string) func() (int64, error) { return nil }

func fileSystemSpace(string) (free, size int64, err error) { return 0, 0, errors.ErrUnsupported }

func allocatedBytes(string) int64 { return 0 }
