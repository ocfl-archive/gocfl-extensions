# NNNN-indexer

This OCFL extension provides support for indexing content.

Further information can be found in [NNNN-indexer.md](NNNN-indexer.md).

## Usage

### Activation

Extensions must be explicitly activated by importing them for their side effects (using the blank identifier `_`). This registers the extension within the `gocfl` library.

```go
import _ "github.com/ocfl-archive/gocfl-extensions/pkg/extension/ext_NNNN_indexer"
```

### Manual Initialization

For active use, this extension must be manually initialized.

```go
// Initialize the indexer extension with service address, configuration, local cache and logger
ext_NNNN_indexer.Init(addr, &conf.Indexer, localCache, logger)
```

### Optional YARA-X Support

YARA-X is not required for the standard build. To enable it, add the optional indexer module and import it for side effects in the application:

```go
import _ "github.com/ocfl-archive/indexer/v3/yarax"
```

Then compile with CGO and the `yarax` build tag:

```bash
CGO_ENABLED=1 go build -tags yarax ...
```

The optional module currently requires the matching indexer `v3.0.51` release and the native `yara_x_capi` library. Publish that indexer release before using the module outside the local workspace. If the optional module is not imported, the indexer extension works without YARA-X; enabling the `yarax` configuration in that case returns an initialization error.
