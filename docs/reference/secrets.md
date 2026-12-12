# Local Secrets (v11.26.1)

A local operator can keep a password out of cross-agent facts. Use an interactive
terminal on your own machine. Never send the value to an agent or type it as a
command argument.

1. Run `sage-gui secrets init` once per OS account. Choose a separate strong
   passphrase (at least 12 bytes) and confirm it. Input is hidden.
2. Run `sage-gui secrets put`. Enter that passphrase, then the single-line
   secret at the hidden prompt. Save the returned reference. For example:
   `sage://secrets/0123456789abcdef0123456789abcdef`.
3. Give only the reference to an agent. It can remember which reference
   belongs to a service. A reference confers no permissions and cannot be
   resolved through MCP, REST or federation.
4. To display a value locally, run `sage-gui secrets show REFERENCE` and
   enter your passphrase. This prints the value in your terminal, including
   its scrollback. Redirection of the value is refused.
5. To rotate, put a new value, update references, revoke the old credential
   at its issuer and run `sage-gui secrets delete OLD_REFERENCE`. Deletion
   removes the local file only. It cannot revoke an issued credential.

## Storage and recovery

The CLI keeps a separate vault.key and encrypted records in the sage-secrets
directory under the OS user configuration directory (on macOS:
`~/Library/Application Support/sage-secrets`). All nodes run by the same OS
user share this directory. Each encrypted record binds its random ID to its
value. The store uses the SAGE vault library (Argon2id and AES-256-GCM)
with its own key, independent of ledger encryption. No daemon is required.

Back up the entire directory separately. Node and memory backups are not a
recovery plan for Secrets. Losing the key file or passphrase loses access.
There is no remote recovery, agent grant or passphrase reset in this version.

## Accidental disclosure checks

The MCP dispatcher checks remember, turn, reflect, task, pipe, message
send/reply/handoff/close and governance proposal arguments before tool dispatch.
POST /v1/memory/submit checks content, domain, provider, tags and knowledge
triples before processing. A detected credential returns an MCP tool error or
HTTP 400 with generic guidance. Remove the value and retry with the reference.

These heuristics cover common password and token assignments, selected token
prefixes, bearer strings and private key headers. They can flag examples in
code and miss unlabeled values. They do not inspect all ingestion paths,
existing memories, external client logs or the consensus state machine.
Do not paste secrets into a client to test detection.
