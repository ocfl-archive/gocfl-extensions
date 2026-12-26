package ext_NNNN_thumbnail

import (
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/je4/utils/v2/pkg/zLogger"
	thumbnaildata "github.com/ocfl-archive/gocfl-extensions/pkg/extension/ext_NNNN_thumbnail/data"
	"github.com/rs/zerolog"
	"go.ub.unibas.ch/config/pkg/types"
)

func quoteShellArg(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'"'"'`) + "'"
}

func formatScriptCommand(goos, script, scriptPath, fnCommand string) string {
	if goos == "windows" {
		args := ""
		if len(fnCommand) > len(script)+1 {
			args = fnCommand[len(script)+1:]
		}
		return fmt.Sprintf("powershell -File \"%s\" %s", filepath.ToSlash(scriptPath), args)
	}
	args := ""
	if len(fnCommand) > len(script) {
		args = fnCommand[len(script):]
	}
	return "bash -c " + quoteShellArg(quoteShellArg(scriptPath)+args)
}

func Autoconfig(conf *ConfigThumbnail, scripts map[string]string, logger zLogger.ZLogger) (types.MiniConfig, error) {
	if logger == nil {
		l := zerolog.Nop()
		logger = &l
	}
	prgs := DetectPrg(logger)
	if conf == nil {
		conf = &ConfigThumbnail{}
	}
	miniConfig := types.MiniConfig{}

	if _, err := toml.Decode(thumbnaildata.ThumbnailConfigString, conf); err != nil {
		logger.Fatal().Err(err).Msg("cannot decode internal:thumbnail/thumbnail.toml")
	}
	for key, fn := range conf.Function {
		if !SWAvailable(fn.Command, prgs, logger) {
			logger.Info().Msgf("removing function %s", key)
			delete(conf.Function, key)
			continue
		}
		var isScript bool
		for script := range scripts {
			if strings.HasPrefix(fn.Command, script) {
				isScript = true
			}
		}
		if !isScript {
			if !strings.HasPrefix(fn.Command, "%%") {
				logger.Info().Msgf("removing function %s - no script and no prefix %%", key)
				delete(conf.Function, key)
				continue
			} else {
				conf.Function[key].Command = SWDoReplace(fn.Command, prgs)
			}
			miniConfig[fmt.Sprintf("function.%s.command", strings.ToLower(key))] = fn.Command
		}
	}
	return miniConfig, nil
}

func InitConfig(conf *ConfigThumbnail, scriptFolder string, logger zLogger.ZLogger) (*ConfigThumbnail, types.MiniConfig, error) {
	if logger == nil {
		l := zerolog.Nop()
		logger = &l
	}
	prgs := DetectPrg(logger)
	var scripts = map[string]string{}
	miniConfig := types.MiniConfig{}

	//newConf := &config.Thumbnail{Function: map[string]*config.ThumbnailFunction{}}
	if _, err := toml.Decode(thumbnaildata.ThumbnailConfigString, conf); err != nil {
		logger.Error().Err(err).Msg("cannot decode thumbnail config")
	}
	/*
		for key, fn := range newConf.Function {
			conf.Function[key] = fn
		}
	*/

	// get all script files
	files, err := fs.ReadDir(thumbnaildata.ThumbnailFS, "scripts")
	if err != nil {
		logger.Fatal().Err(err).Msg("cannot read internal:thumbnail/scripts")
	}
	if len(files) > 0 {
		if err := os.MkdirAll(scriptFolder, 0755); err != nil {
			logger.Fatal().Err(err).Msgf("cannot create script folder: %s", scriptFolder)
		}
	}
	// copy the script files while replacing software variables
	for _, f := range files {
		script := f.Name()
		contentBytes, err := fs.ReadFile(thumbnaildata.ThumbnailFS, path.Join("scripts", script))
		if err != nil {
			logger.Fatal().Err(err).Msgf("cannot read script %s", script)
		}
		contentStr := string(contentBytes)
		// ignore script, if we do not have the software for it
		if !SWAvailable(contentStr, prgs, logger) {
			logger.Info().Msgf("ignoring script %s", script)
			continue
		}
		contentStr = SWDoReplace(contentStr, prgs)
		logger.Info().Msgf("storing script %s", path.Join(scriptFolder, script))
		if err := os.WriteFile(path.Join(scriptFolder, script), []byte(contentStr), 0755); err != nil {
			logger.Error().Msgf("cannot write script file: %v", err)
			continue
		}
		scripts[script] = path.Join(scriptFolder, script)
	}
	for key, fn := range conf.Function {
		if !SWAvailable(fn.Command, prgs, logger) {
			logger.Info().Msgf("removing function %s", key)
			delete(conf.Function, key)
			continue
		}
		//		var isScript bool
		for script, p := range scripts {
			if strings.HasPrefix(fn.Command, script) {
				//				isScript = true
				conf.Function[key].Command = formatScriptCommand(runtime.GOOS, script, p, fn.Command)
				miniConfig[fmt.Sprintf("function.%s.command", strings.ToLower(key))] = conf.Function[key].Command
				break
			}
		}
		/*
			if !isScript && !strings.HasPrefix(fn.Command, "%%") {
				logger.Info().Msgf("removing function %s - no script and no prefix %%", key)
				delete(conf.Function, key)
				continue
			}
		*/
		conf.Function[key].Command = SWDoReplace(fn.Command, prgs)
		miniConfig[fmt.Sprintf("function.%s.command", strings.ToLower(key))] = conf.Function[key].Command
		miniConfig[fmt.Sprintf("function.%s.id", strings.ToLower(key))] = conf.Function[key].ID
		miniConfig[fmt.Sprintf("function.%s.title", strings.ToLower(key))] = conf.Function[key].Title
		miniConfig[fmt.Sprintf("function.%s.pronoms", strings.ToLower(key))] = conf.Function[key].Pronoms
		miniConfig[fmt.Sprintf("function.%s.mime", strings.ToLower(key))] = conf.Function[key].Mime
		miniConfig[fmt.Sprintf("function.%s.timeout", strings.ToLower(key))] = conf.Function[key].Timeout.String()

	}
	return conf, miniConfig, nil
}

var (
	_ = Autoconfig
	_ = InitConfig
)
