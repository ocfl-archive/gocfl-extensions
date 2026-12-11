// Package ext_NNNN_indexer provides automatic configuration and optimization
// for metadata extraction and indexing tools.
package ext_NNNN_indexer

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"image"
	"image/png"
	"io"
	"net/http"
	"os"
	"os/user"
	"path/filepath"
	"time"

	"emperror.dev/errors"
	"github.com/ocfl-archive/gocfl-extensions/pkg/extension/detectprg"
	"github.com/ocfl-archive/gocfl/v3/pkg/ocfllogger"
	ironmaiden "github.com/ocfl-archive/indexer/v3/pkg/indexer"
	"go.ub.unibas.ch/config/pkg/types"
)

// Autoconfig optimizes the IndexerConfig based on available system tools and running services,
// using the centralized deduplicated detectprg detector.
func Autoconfig(conf *ironmaiden.IndexerConfig, logger ocfllogger.OCFLLogger) (types.MiniConfig, error) {
	if conf == nil {
		return types.MiniConfig{}, nil
	}
	miniConfig := types.MiniConfig{}

	if conf.Siegfried.SignatureFile == "" {
		current, err := user.Current()
		if err != nil {
			return nil, errors.Wrap(err, "cannot get current user")
		}
		fp := filepath.Join(current.HomeDir, "siegfried", "default.sig")
		fi, err := os.Stat(fp)
		if err == nil && !fi.IsDir() {
			conf.Siegfried.SignatureFile = fp
		} else {
			conf.Siegfried.SignatureFile = "internal"
		}
		miniConfig["siegfried.signaturefile"] = conf.Siegfried.SignatureFile
	}
	miniConfig["siegfried.enabled"] = conf.Siegfried.Enabled

	if conf.FFMPEG.Enabled {
		if ffprobepath, ok := detectprg.CheckProgram(detectprg.ProgramFFProbe, conf.FFMPEG.FFProbe); ok {
			conf.FFMPEG.FFProbe = ffprobepath
		} else {
			conf.FFMPEG.Enabled = false
		}
		if !conf.FFMPEG.Enabled && logger != nil {
			logger.Info().Msg("FFMPEG/FFProbe disabled - tool not found")
		}
		miniConfig["ffmpeg.enabled"] = conf.FFMPEG.Enabled
		miniConfig["ffmpeg.ffprobe"] = conf.FFMPEG.FFProbe
	}

	if conf.ImageMagick.Enabled {
		if convertpath, ok := detectprg.CheckProgram(detectprg.ProgramMagickConvert, conf.ImageMagick.Convert); ok {
			conf.ImageMagick.Convert = convertpath
		} else {
			conf.ImageMagick.Enabled = false
		}
		if identifypath, ok := detectprg.CheckProgram(detectprg.ProgramMagickIdentify, conf.ImageMagick.Identify); ok {
			conf.ImageMagick.Identify = identifypath
		} else {
			conf.ImageMagick.Enabled = false
		}
		if !conf.ImageMagick.Enabled && logger != nil {
			logger.Info().Msg("ImageMagick disabled - tool not found")
		}
		miniConfig["imagemagick.enabled"] = conf.ImageMagick.Enabled
		miniConfig["imagemagick.identify"] = conf.ImageMagick.Identify
		miniConfig["imagemagick.convert"] = conf.ImageMagick.Convert
	}

	if conf.Tika.Enabled {
		tikaoptimize := func() error {
			if conf.Tika.AddressMeta == "" {
				conf.Tika.AddressMeta = "http://localhost:9998/meta"
			}
			baseImage := image.NewRGBA(image.Rect(0, 0, 10, 10))
			imageBuffer := bytes.NewBuffer(nil)
			if err := png.Encode(imageBuffer, baseImage); err != nil {
				return errors.Wrap(err, "png.Encode")
			}
			client := &http.Client{}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
			defer cancel()
			reader := bytes.NewBuffer(imageBuffer.Bytes())
			req, err := http.NewRequestWithContext(ctx, http.MethodPut, conf.Tika.AddressMeta, reader)
			if err != nil {
				return errors.Wrapf(err, "cannot create tika request - %v", conf.Tika.AddressMeta)
			}
			req.Header.Add("Accept", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				conf.Tika.Enabled = false
				return nil
			}
			defer func() {
				_ = resp.Body.Close()
			}()

			if resp.StatusCode != http.StatusOK {
				conf.Tika.Enabled = false
				return nil
			}
			bodyData, err := io.ReadAll(resp.Body)
			if err != nil {
				return errors.Wrapf(err, "cannot read tika response - %v", conf.Tika.AddressMeta)
			}
			var meta = &struct {
				Width  string
				Height string
			}{}
			if err := json.Unmarshal(bodyData, meta); err != nil {
				conf.Tika.Enabled = false
				return nil
			}
			if meta.Width != "10" || meta.Height != "10" {
				conf.Tika.Enabled = false
				return nil
			}
			return nil
		}
		if err := tikaoptimize(); err != nil {
			return nil, errors.Wrap(err, "tikaoptimize")
		}
		if !conf.Tika.Enabled && logger != nil {
			logger.Info().Msg("Tika disabled - service unreachable or invalid response")
		}
		miniConfig["tika.enabled"] = conf.Tika.Enabled
		miniConfig["tika.addressmeta"] = conf.Tika.AddressMeta
	}
	miniConfig["enabled"] = conf.Enabled
	miniConfig["optimize"] = false
	return miniConfig, nil
}
