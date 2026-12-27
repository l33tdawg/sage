//go:build !darwin

package appupdate

func markPendingUpdateStartup(string) error { return nil }

func platformStartPendingUpdateRecovery(string) (func(), func(), error) {
	return func() {}, func() {}, nil
}
