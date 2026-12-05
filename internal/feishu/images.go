package feishu

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

const imageRenderTimeout = 10 * time.Second
const maxPNGBytes = 8 * 1024 * 1024

func svgZoom(svg string) float64 {
	var dimensions struct {
		Width  float64 `xml:"width,attr"`
		Height float64 `xml:"height,attr"`
	}
	if xml.Unmarshal([]byte(svg), &dimensions) != nil {
		return 1
	}
	largest := max(dimensions.Width, dimensions.Height)
	switch {
	case largest > 4096:
		return 4096 / largest
	case largest > 2800:
		return 1
	case largest > 1800:
		return 1.5
	default:
		return 2
	}
}

func RasterizeSVG(ctx context.Context, svg string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, imageRenderTimeout)
	defer cancel()
	code := `import pathlib,sys,resvg_py; fonts=[str(p) for p in pathlib.Path('/usr/share/fonts/opentype/noto').glob('NotoSansCJK-*.ttc')]; sys.stdout.buffer.write(resvg_py.svg_to_bytes(sys.stdin.read(),font_files=fonts,zoom=float(sys.argv[1])))`
	command := exec.CommandContext(ctx, "uv", "run", "--no-project", "--index-url", "https://bytedpypi.byted.org/simple", "--with", "resvg-py", "python3", "-c", code, strconv.FormatFloat(svgZoom(svg), 'f', -1, 64))
	command.Stdin = strings.NewReader(svg)
	command.WaitDelay = time.Second
	png, err := command.Output()
	if len(png) > maxPNGBytes {
		return nil, fmt.Errorf("rasterized PNG exceeds 8 MiB")
	}
	return png, err
}

func (cards *Cards) imageKey(ctx context.Context, svg string) string {
	if svg == "" || cards.Bot == nil {
		return ""
	}
	digest := sha256.Sum256([]byte(svg))
	key := "img_cache:" + hex.EncodeToString(digest[:])
	cards.mu.Lock()
	saved := cards.imgCache[key]
	cards.mu.Unlock()
	if saved != "" {
		return saved
	}
	cards.imageMu.Lock()
	defer cards.imageMu.Unlock()
	saved, err := cards.Store.Meta(ctx, key)
	if err != nil {
		return ""
	}
	if saved == "" {
		if cards.Rasterizer == nil {
			return ""
		}
		renderContext, cancel := context.WithTimeout(ctx, imageRenderTimeout)
		defer cancel()
		png, err := cards.Rasterizer(renderContext, svg)
		if err != nil || len(png) == 0 || len(png) > maxPNGBytes {
			return ""
		}
		saved, err = cards.Bot.UploadImage(renderContext, png)
		if err != nil {
			return ""
		}
		if err := cards.Store.Write(ctx, func(transaction *store.Tx) error {
			return transaction.SetMeta(key, saved)
		}); err != nil {
			return ""
		}
	}
	cards.mu.Lock()
	cards.imgCache[key] = saved
	cards.mu.Unlock()
	return saved
}
