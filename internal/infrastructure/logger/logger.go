package logger

import (
	"os"
	"strings"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/natefinch/lumberjack.v2"
)

// NewLogger создаёт логгер с ротацией файлов
func NewLogger(processID, logDir string, rotationSizeMB, rotationAgeDays int) (*zap.Logger, error) {
	// Создаём директорию для логов
	if err := os.MkdirAll(logDir, 0755); err != nil {
		return nil, err
	}

	// Формируем путь к файлу через strings.Builder (как вы просили)
	var sb strings.Builder
	sb.WriteString(logDir)
	sb.WriteString("/")
	sb.WriteString(processID)
	sb.WriteString(".log")
	filename := sb.String()

	rotator := &lumberjack.Logger{
		Filename: filename,
		MaxSize:  rotationSizeMB,
		MaxAge:   rotationAgeDays,
	}

	ws := zapcore.AddSync(rotator)
	encoderConfig := zap.NewProductionEncoderConfig()
	core := zapcore.NewCore(
		zapcore.NewJSONEncoder(encoderConfig),
		ws,
		zapcore.InfoLevel,
	)

	logger := zap.New(core, zap.AddCaller())
	return logger, nil
}
