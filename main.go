package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type Config struct {
	Out         string
	URLTemplate string

	MinLat float64
	MinLon float64
	MaxLat float64
	MaxLon float64

	MinZoom int
	MaxZoom int

	TileType    string
	Concurrency int
	Timeout     time.Duration
	Retries     int
	UserAgent   string

	Name string
}

type TileJob struct {
	Z int
	X int
	Y int // XYZ y
}

func main() {
	cfg := Config{}

	flag.StringVar(&cfg.Out, "out", "output.mbtiles", "Output MBTiles file")
	flag.StringVar(&cfg.URLTemplate, "url", "http://192.168.5.176:8080/tile/{z}/{x}/{y}.png", "Tile URL template, e.g. https://host/{z}/{x}/{y}.png (XYZ y)")
	flag.Float64Var(&cfg.MinLat, "minLat", 50.534, "Min latitude")
	flag.Float64Var(&cfg.MinLon, "minLon", 3.163, "Min longitude")
	flag.Float64Var(&cfg.MaxLat, "maxLat", 53.768, "Max latitude")
	flag.Float64Var(&cfg.MaxLon, "maxLon", 7.273, "Max longitude")
	flag.IntVar(&cfg.MinZoom, "minZoom", 0, "Minimum zoom")
	flag.IntVar(&cfg.MaxZoom, "maxZoom", 15, "Maximum zoom")
	flag.StringVar(&cfg.TileType, "type", "png", "Tile format extension/type (png/jpg/pbf/...)")
	flag.IntVar(&cfg.Concurrency, "concurrency", runtime.NumCPU()*2, "Download concurrency")
	flag.DurationVar(&cfg.Timeout, "timeout", 20*time.Second, "HTTP timeout per request")
	flag.IntVar(&cfg.Retries, "retries", 3, "Retries per tile on non-200")
	flag.StringVar(&cfg.UserAgent, "ua", "mbtiles-maker/1.0", "HTTP User-Agent")
	flag.StringVar(&cfg.Name, "name", "", "Metadata Name")
	flag.Parse()

	if cfg.URLTemplate == "" {
		fatalf("missing -url")
	}
	if cfg.MinZoom < 0 || cfg.MaxZoom < 0 || cfg.MinZoom > cfg.MaxZoom {
		fatalf("invalid zoom range")
	}
	if cfg.MinLat > cfg.MaxLat || cfg.MinLon > cfg.MaxLon {
		fatalf("invalid bounds (min > max)")
	}

	if cfg.Name == "" {
		cfg.Name = strings.TrimSuffix(cfg.Out, ".mbtiles")
	}

	// Limit to Web Mercator valid latitude range.
	cfg.MinLat = clamp(cfg.MinLat, -85.05112878, 85.05112878)
	cfg.MaxLat = clamp(cfg.MaxLat, -85.05112878, 85.05112878)

	if err := os.RemoveAll(cfg.Out); err != nil {
		fatalf("remove output: %v", err)
	}

	db, err := openAndInitMBTiles(cfg.Out, cfg)
	if err != nil {
		fatalf("init db: %v", err)
	}
	defer db.Close()

	fmt.Printf("Writing %s\n", cfg.Out)
	fmt.Printf("Bounds: (%.6f, %.6f) to (%.6f, %.6f)\n", cfg.MinLat, cfg.MinLon, cfg.MaxLat, cfg.MaxLon)
	fmt.Printf("Zooms: %d..%d\n", cfg.MinZoom, cfg.MaxZoom)
	fmt.Printf("Concurrency: %d\n", cfg.Concurrency)

	client := &http.Client{
		Timeout: cfg.Timeout,
	}

	ctx := context.Background()

	start := time.Now()
	var totalTiles uint64
	var storedTiles uint64
	var failedTiles uint64

	// Progress printer
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				t := atomic.LoadUint64(&totalTiles)
				s := atomic.LoadUint64(&storedTiles)
				f := atomic.LoadUint64(&failedTiles)
				fmt.Printf("\rQueued: %d | Stored: %d | Failed: %d", t, s, f)
			case <-done:
				return
			}
		}
	}()

	// Work channel
	jobs := make(chan TileJob, cfg.Concurrency*4)

	// Writer goroutine: insert tiles (single writer is simplest/fast enough with prepared stmt + tx per zoom)
	errCh := make(chan error, 1)

	// Start workers
	var wg sync.WaitGroup
	for i := 0; i < cfg.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobs {
				url := renderURL(cfg.URLTemplate, job.Z, job.X, job.Y)
				data, ok := fetchWithRetry(ctx, client, url, cfg.UserAgent, cfg.Retries)
				if !ok {
					atomic.AddUint64(&failedTiles, 1)
					continue
				}
				if err := insertTile(db, job.Z, job.X, job.Y, data); err != nil {
					select {
					case errCh <- err:
					default:
					}
					return
				}
				atomic.AddUint64(&storedTiles, 1)
			}
		}()
	}

	// Enqueue tiles by zoom
	for z := cfg.MinZoom; z <= cfg.MaxZoom; z++ {
		xMin, yMin, xMax, yMax := tileRangeForBounds(cfg.MinLat, cfg.MinLon, cfg.MaxLat, cfg.MaxLon, z)
		fmt.Printf("\nZoom %d: x %d..%d, y %d..%d\n", z, xMin, xMax, yMin, yMax)

		for x := xMin; x <= xMax; x++ {
			for y := yMin; y <= yMax; y++ {
				atomic.AddUint64(&totalTiles, 1)
				jobs <- TileJob{Z: z, X: x, Y: y}
			}
		}
	}

	close(jobs)

	// Wait for workers or error
	waitCh := make(chan struct{})
	go func() {
		wg.Wait()
		close(waitCh)
	}()

	select {
	case err := <-errCh:
		close(done)
		fatalf("\nerror: %v", err)
	case <-waitCh:
		close(done)
	}

	fmt.Printf("Duration:     %s\n", time.Since(start).String())
	fmt.Printf("\nCheckpointing DB.\n")
	if _, err := db.Exec("PRAGMA wal_checkpoint(FULL);"); err != nil {
		fatalf("pragma failed: %s", err)
	}

	fmt.Printf("\nDone.\n")
	fmt.Printf("Total queued: %d\n", atomic.LoadUint64(&totalTiles))
	fmt.Printf("Stored:       %d\n", atomic.LoadUint64(&storedTiles))
	fmt.Printf("Failed:       %d\n", atomic.LoadUint64(&failedTiles))
	fmt.Printf("Duration:     %s\n", time.Since(start).String())
	fmt.Printf("Tiles/sec:    %0.1f\n", float64(time.Since(start).Seconds())/float64(atomic.LoadUint64(&totalTiles)))
}

// --- MBTiles / SQLite ---

func openAndInitMBTiles(path string, cfg Config) (*sql.DB, error) {
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		return nil, err
	}

	// Performance pragmas
	pragmas := []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA synchronous=NORMAL;",
		"PRAGMA temp_store=MEMORY;",
		"PRAGMA cache_size=-200000;", // ~200MB page cache (negative is KB)
		"PRAGMA foreign_keys=ON;",
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			return nil, fmt.Errorf("pragma failed: %w", err)
		}
	}

	schema := `
CREATE TABLE metadata (name TEXT PRIMARY KEY, value TEXT);
CREATE TABLE tiles (
  zoom_level INTEGER NOT NULL,
  tile_column INTEGER NOT NULL,
  tile_row INTEGER NOT NULL,
  tile_data BLOB NOT NULL,
  PRIMARY KEY (zoom_level, tile_column, tile_row)
);
`
	if _, err := db.Exec(schema); err != nil {
		return nil, err
	}

	// Minimal metadata. You can add more as needed.
	// bounds in lon/lat order per MBTiles convention: minLon,minLat,maxLon,maxLat
	bounds := fmt.Sprintf("%.6f,%.6f,%.6f,%.6f", cfg.MinLon, cfg.MinLat, cfg.MaxLon, cfg.MaxLat)

	// center as lon,lat,zoom (pick mid zoom)
	centerLon := (cfg.MinLon + cfg.MaxLon) / 2
	centerLat := (cfg.MinLat + cfg.MaxLat) / 2
	centerZoom := (cfg.MinZoom + cfg.MaxZoom) / 2
	center := fmt.Sprintf("%.6f,%.6f,%d", centerLon, centerLat, centerZoom)

	meta := map[string]string{
		"name":        cfg.Name,
		"format":      strings.ToLower(cfg.TileType),
		"bounds":      bounds,
		"center":      center,
		"minzoom":     fmt.Sprintf("%d", cfg.MinZoom),
		"maxzoom":     fmt.Sprintf("%d", cfg.MaxZoom),
		"type":        "baselayer",
		"version":     "1",
		"attribution": "",
	}

	tx, err := db.Begin()
	if err != nil {
		return nil, err
	}
	stmt, err := tx.Prepare(`INSERT INTO metadata(name,value) VALUES(?,?)`)
	if err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	for k, v := range meta {
		if _, err := stmt.Exec(k, v); err != nil {
			_ = stmt.Close()
			_ = tx.Rollback()
			return nil, err
		}
	}
	_ = stmt.Close()
	if err := tx.Commit(); err != nil {
		return nil, err
	}

	return db, nil
}

// insertTile stores using MBTiles tile_row (TMS, flipped Y)
func insertTile(db *sql.DB, z, x, yXYZ int, data []byte) error {
	tmsY := xyzToTmsY(z, yXYZ)
	_, err := db.Exec(
		`INSERT OR REPLACE INTO tiles(zoom_level, tile_column, tile_row, tile_data) VALUES(?,?,?,?)`,
		z, x, tmsY, data,
	)
	return err
}

func xyzToTmsY(z, y int) int {
	n := (1 << uint(z))
	return (n - 1) - y
}

// --- Tile math (Web Mercator) ---

func latLonToTileXY(latDeg, lonDeg float64, zoom int) (x, y float64) {
	latRad := latDeg * math.Pi / 180.0
	n := math.Pow(2, float64(zoom))
	x = n * ((lonDeg + 180.0) / 360.0)
	y = n * (1.0 - (math.Log(math.Tan(latRad)+1.0/math.Cos(latRad)) / math.Pi)) / 2.0
	return
}

// tileRangeForBounds returns inclusive XYZ ranges for a bounding box.
// y increases southwards in XYZ.
func tileRangeForBounds(minLat, minLon, maxLat, maxLon float64, zoom int) (xMin, yMin, xMax, yMax int) {
	// Note: maxLat is northmost, minLat is southmost.
	x1, y1 := latLonToTileXY(maxLat, minLon, zoom) // NW corner
	x2, y2 := latLonToTileXY(minLat, maxLon, zoom) // SE corner

	// floor for mins, floor for maxs after subtracting epsilon is tricky; use int(math.Floor()) and clamp.
	xMin = int(math.Floor(min(x1, x2)))
	xMax = int(math.Floor(max(x1, x2)))
	yMin = int(math.Floor(min(y1, y2)))
	yMax = int(math.Floor(max(y1, y2)))

	// clamp to valid range [0, 2^z - 1]
	limit := (1 << uint(zoom)) - 1
	xMin = clampInt(xMin, 0, limit)
	xMax = clampInt(xMax, 0, limit)
	yMin = clampInt(yMin, 0, limit)
	yMax = clampInt(yMax, 0, limit)

	return
}

// --- HTTP fetch ---

func fetchWithRetry(ctx context.Context, client *http.Client, url, ua string, retries int) ([]byte, bool) {
	var lastErr error
	backoff := 200 * time.Millisecond

	for attempt := 0; attempt <= retries; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, false
		}
		req.Header.Set("User-Agent", ua)

		resp, err := client.Do(req)
		if err == nil && resp != nil {
			defer resp.Body.Close()
			if resp.StatusCode == 200 {
				b, err := io.ReadAll(resp.Body)
				if err == nil && len(b) > 0 {
					return b, true
				}
				lastErr = err
			} else {
				// Drain body to reuse connections
				_, _ = io.Copy(io.Discard, resp.Body)
				lastErr = fmt.Errorf("status %d", resp.StatusCode)
			}
		} else {
			lastErr = err
		}

		// retry
		if attempt < retries {
			time.Sleep(backoff)
			backoff = time.Duration(float64(backoff) * 1.6)
		}
	}

	_ = lastErr
	return nil, false
}

// --- URL template ---

func renderURL(tpl string, z, x, y int) string {
	s := tpl
	s = strings.ReplaceAll(s, "{z}", fmt.Sprintf("%d", z))
	s = strings.ReplaceAll(s, "{x}", fmt.Sprintf("%d", x))
	s = strings.ReplaceAll(s, "{y}", fmt.Sprintf("%d", y))
	return s
}

// --- utils ---

func clamp(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func min(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}
func max(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
