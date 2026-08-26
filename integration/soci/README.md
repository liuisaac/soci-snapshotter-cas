# SOCI integration templates

The authoritative integration procedure is `../../docs/SOCI_INTEGRATION.md`.

- `build_hook.go.txt` shows how to feed the existing inflate loop into `layer.Sink`.
- `spanmanager_adapter.go.txt` shows how to preserve the stock span path as the overlay fallback and publish already-inflated windows.

The files use `.txt` intentionally because they reference private branch types and must be placed at the corresponding hook points inside Isaac's fork rather than compiled in this standalone module.
