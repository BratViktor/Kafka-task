package logger

import (
	"fmt"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/natefinch/lumberjack.v2"
)

// NewLogger инициализирует новый объект zap.Logger с настройками ротации журналов
func NewLogger(processID string, rotationSize, rotationCount int) *zap.Logger {
	// Настроить Lumberjack для обработки ротации журналов по размеру и возрасту
	w := zapcore.AddSync(&lumberjack.Logger{
		Filename: fmt.Sprintf("%s/%s.log", processID), // Путь к файлу журнала в зависимости от идентификатора процесса
		MaxSize:  rotationSize,                        // Перемещать журнал при достижении размера rotationSize МБ
		MaxAge:   rotationCount,                       // Количество дней хранения старых файлов журнала
	})
	// Настроить основные параметры ведения журнала
	core := zapcore.NewCore(
		zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), // Использовать формат JSON для записей в журнале
		w,                 // Настроить модуль записи в журнал с параметрами ротации
		zapcore.InfoLevel, // Установить минимальный уровень журнала на «Info»
	)
	return zap.New(core, zap.AddCaller())
}
