//go:build !darwin

package updateprocess

import "errors"

// ForPID is available only to the macOS update recovery helper.
func ForPID(int) (Identity, error) {
	return Identity{}, errors.New("process start identity is supported only on macOS")
}

// Lookup is available only to the macOS update recovery helper.
func Lookup(int) (Identity, error) {
	return Identity{}, errors.New("process start identity is supported only on macOS")
}
