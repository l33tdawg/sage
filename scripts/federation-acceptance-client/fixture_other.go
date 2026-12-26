//go:build !linux && !darwin

package main

import "errors"

func routeFixture(_, _, _ string) error {
	return errors.New("route fixture requires the acceptance container")
}
