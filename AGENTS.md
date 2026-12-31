# consolenode

All product code is Blood (`.blood`). Keep runtime code in Blood, not shell/Python.
Build: `blood build --release main.blood -o bin/consolenode` · Test: `blood test` · Lint: `blood lint`.
Wire types/signing live in `spec.blood`; UTXO/consensus in `chain.blood`; persistence in `store.blood`; RandomX in `pow.blood`; Stratum in `stratum.blood`; HTTP/P2P in `rpc.blood`/`p2p.blood`.
