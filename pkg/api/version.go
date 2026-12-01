package api

// Build metadata variables populated via -ldflags at compile time.
var (
	BuildVersion = "dev"
	GitCommit    = "unknown"
	BuildTime    = "unknown"
)

// BuildInfo describes the service build metadata returned by GET /version.
type BuildInfo struct {
	Service   string `json:"service"`
	Version   string `json:"version"`
	GitCommit string `json:"gitCommit"`
	BuildTime string `json:"buildTime"`
}
