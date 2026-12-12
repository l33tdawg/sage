package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/l33tdawg/sage/internal/vault"
	"golang.org/x/term"
)

const secretUsage = "secrets init | put | show <reference> | delete <reference>"
const referenceScheme = "sage://secrets/"

func secretID(ref string) (string, error) {
	id, ok := strings.CutPrefix(ref, referenceScheme)
	if ok && len(id) == 32 && strings.ToLower(id) == id {
		if _, err := hex.DecodeString(id); err == nil {
			return id, nil
		}
	}
	return "", errors.New("expected a SAGE Secrets reference")
}

// The operator store is per OS user, independent of node migration, ledger
// encryption, and SAGE_HOME backups. Never use daemon unlock credentials.
func runSecrets(args []string) error {
	if len(args) == 0 {
		return errors.New(secretUsage)
	}
	var id string
	var err error
	switch args[0] {
	case "init", "put":
		if len(args) != 1 {
			return errors.New(secretUsage)
		}
	case "show", "delete":
		if len(args) != 2 {
			return errors.New(secretUsage)
		}
		id, err = secretID(args[1])
		if err != nil {
			return err
		}
	default:
		return errors.New(secretUsage)
	}
	if !term.IsTerminal(int(os.Stdin.Fd())) || !term.IsTerminal(int(os.Stderr.Fd())) || (args[0] == "show" && !term.IsTerminal(int(os.Stdout.Fd()))) {
		return errors.New("SAGE Secrets requires an interactive terminal; show cannot be redirected")
	}
	base, err := os.UserConfigDir()
	if err != nil {
		return err
	}
	dir := filepath.Join(base, "sage-secrets")
	key := filepath.Join(dir, "vault.key")
	read := func(prompt string) ([]byte, error) {
		if _, promptErr := fmt.Fprint(os.Stderr, prompt); promptErr != nil {
			return nil, promptErr
		}
		b, e := term.ReadPassword(int(os.Stdin.Fd()))
		fmt.Fprintln(os.Stderr)
		if e != nil || len(bytes.TrimSpace(b)) == 0 {
			clear(b)
			return nil, errors.New("hidden input required")
		}
		return b, nil
	}
	pass, err := read("Secrets passphrase: ")
	if err != nil {
		return err
	}
	defer clear(pass)
	if args[0] == "init" {
		if len(pass) < 12 {
			return errors.New("use a passphrase of at least 12 bytes")
		}
		again, e := read("Confirm passphrase: ")
		if e != nil {
			return e
		}
		defer clear(again)
		if !bytes.Equal(pass, again) {
			return errors.New("passphrases do not match")
		}
		if err = os.MkdirAll(base, 0700); err != nil {
			return err
		}
		// Exclusive directory creation prevents concurrent init replacing a key.
		if err = os.Mkdir(dir, 0700); err != nil {
			return err
		}
		return vault.Init(key, string(pass))
	}
	v, err := vault.Open(key, string(pass))
	if err != nil {
		return fmt.Errorf("cannot unlock local Secrets store (initialize once with secrets init): %w", err)
	}
	if args[0] == "put" {
		value, e := read("Secret (one line): ")
		if e != nil {
			return e
		}
		defer clear(value)
		ref, e := putSecret(dir, v, value)
		if e != nil {
			return e
		}
		_, e = fmt.Println(ref)
		return e
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	value, err := loadSecret(root, v, id)
	if err != nil {
		return err
	}
	defer clear(value)
	if args[0] == "delete" {
		return root.Remove(id)
	}
	_, err = fmt.Fprintf(os.Stdout, "%s\n", value)
	return err
}

func putSecret(dir string, v *vault.Vault, value []byte) (string, error) {
	if len(value) == 0 || !utf8.Valid(value) || bytes.IndexFunc(value, unicode.IsControl) >= 0 {
		return "", errors.New("expected a single line without control characters")
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	id := hex.EncodeToString(raw[:])
	// Authenticate the reference inside the encrypted record to reject swaps.
	record := append([]byte(id), value...)
	defer clear(record)
	data, err := v.Encrypt(record)
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, id)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(path)
		return "", err
	}
	return referenceScheme + id, nil
}

func loadSecret(root *os.Root, v *vault.Vault, id string) ([]byte, error) {
	data, err := root.ReadFile(id)
	if err != nil {
		return nil, err
	}
	record, err := v.Decrypt(data)
	if err != nil || len(record) <= len(id) || !bytes.HasPrefix(record, []byte(id)) {
		clear(record)
		return nil, errors.New("cannot authenticate secret record")
	}
	return record[len(id):], nil
}
