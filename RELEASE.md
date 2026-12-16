# Standalone release candidate v0.1.0-rc.1

This release can demonstrate the verification policy and run as an independent service. Zagnu's database, application code and order book are outside the package. The demo needs no credentials. Live checks require a permitted Cash App Pay customer link, PostgreSQL and Kafka.

## Verify the download

From the directory with the three ZIP files and SHA256SUMS, run `sha256sum -c SHA256SUMS` on Linux. On Windows, run the following in PowerShell.

```powershell
Get-Content SHA256SUMS | ForEach-Object {
    $expected, $archive = $_ -split '  ', 2
    if ((Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash -ne $expected) {
        throw "Checksum mismatch for $archive"
    }
}
```

Extract the archive matching the machine. Use `linux-amd64` for x86-64 Linux, `linux-arm64` for 64-bit ARM Linux and `windows-amd64` for x86-64 Windows. The archives contain a static Go executable, operating instructions, alert rules, a container recipe and dependency notices. Checksums detect corruption. Obtain the manifest from the trusted CI run and compare the revision reported by the binary with the run's checkout.

```sh
./cashtag-verifier version
./cashtag-verifier demo
```

Use `.\cashtag-verifier.exe` on Windows. The demo exits successfully only if all seven synthetic observations produce the expected outcomes. In particular, a service outage preserves the verified state and throttling cannot turn a suspicion into a confirmed change. This checks the parser and decision policy. The [integration suite](README.md#run-the-test-suite) exercises the scheduler, PostgreSQL transactions and Kafka protocol separately.

## Build from source

Use a clean Git checkout, Go 1.26 or later, and Python 3.10 or later for packaging. The running binary does not need Python. Run the tests first, then run `python3 ops/package.py`. The three archives and SHA256SUMS are written to `dist/`. The packaging script embeds the checked-out commit and excludes the test broker from the binary.

## Run the Linux container

From the extracted Linux package directory, copy a trusted Linux CA bundle into the build context. Use a bundle appropriate to your deployment. Do not copy secrets into the build context.

```sh
cp /etc/ssl/certs/ca-certificates.crt .
docker build --network=none -t cashtag-verifier:rc1 .
docker run --rm --read-only --network=none --cap-drop=ALL cashtag-verifier:rc1 demo
```

The container runs as UID 65532. The normal service needs restricted networking and runtime settings from [README.md](README.md). Expose the monitoring port only to trusted probes. Use a read-only filesystem and keep the image's CA bundle updated when rotating trust roots.

## Deployment gates

1. Use an empty dedicated database or an existing installation of this release. Run `cashtag-verifier migrate` with a migration role. The command serializes concurrent runs, records the schema digest, and refuses an incompatible ledger. Pre-release databases without a ledger must be reconciled separately. Never drop existing tables to force a migration.
2. Use separate application credentials with [the documented grants](INTEGRATION.md). Start `cashtag-verifier serve` in sandbox first. Verify `/ready`, monitoring scrapes, broker delivery and alert routing. Confirm the configured client and environment before the first start, which pins the database to that pair.
3. Confirm authorized partner signing and response semantics using a consented sandbox customer. Confirm that enrollment and revoke events carry strictly increasing versions, and that the downstream consumer ignores stale notifications. Keep order book changes disabled.
4. If checks or publication fail, stop the worker and consumer, preserve the database and outbox, and reconcile pending events before resuming. Restart only with a compatible schema. Never replay old messages directly into an order book.

## Validation boundary

CI exercises race-enabled tests, packaged Linux amd64 execution, repeated migration and a network-isolated container demo. ARM64 is cross-compiled. No production credentials, live provider calls, blockchain writes or Zagnu backend are used by the tests. The partner sandbox, production broker and actual host integration require separate validation.
