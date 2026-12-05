package feishu

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os/exec"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func RasterizeSVG(ctx context.Context, svg string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	code := `import pathlib,sys,resvg_py; fonts=[str(p) for p in pathlib.Path('/usr/share/fonts/opentype/noto').glob('NotoSansCJK-*.ttc')]; sys.stdout.buffer.write(resvg_py.svg_to_bytes(sys.stdin.read(),font_files=fonts))`
	command := exec.CommandContext(ctx, "uv", "run", "--no-project", "--index-url", "https://bytedpypi.byted.org/simple", "--with", "resvg-py", "python3", "-c", code)
	command.Stdin = strings.NewReader(svg)
	command.WaitDelay = time.Second
	return command.Output()
}

func (cards *Cards) imageKey(ctx context.Context, svg string) string {
	if svg == "" || cards.Bot == nil {
		return ""
	}
	cards.imageMu.Lock()
	defer cards.imageMu.Unlock()
	digest := sha256.Sum256([]byte(svg))
	key := "img_cache:" + hex.EncodeToString(digest[:])
	saved, err := cards.Store.Meta(ctx, key)
	if err != nil || saved != "" {
		return saved
	}
	if cards.Rasterizer == nil {
		return ""
	}
	renderContext, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	png, err := cards.Rasterizer(renderContext, svg)
	if err != nil || len(png) == 0 {
		return ""
	}
	image, err := cards.Bot.UploadImage(renderContext, png)
	if err != nil {
		return ""
	}
	if err := cards.Store.Write(ctx, func(transaction *store.Tx) error {
		return transaction.SetMeta(key, image)
	}); err != nil {
		return ""
	}
	return image
}
