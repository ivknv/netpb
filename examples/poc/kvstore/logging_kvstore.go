package kvstore

import "log/slog"

type LoggingKVStore struct {
	store    KVStoreService
	counter  int
	logger   *slog.Logger
}

func NewLoggingKVStore(store KVStoreService, workerID string, logger *slog.Logger) *LoggingKVStore {
	logger = logger.With("service", "KVStoreService", "workerID", workerID)
	return &LoggingKVStore{store: store, logger: logger}
}

func (l *LoggingKVStore) SetValue(key, value string) error {
	l.counter++
	l.logger.Info(
		"request ",
		"requestID", l.counter,
		"method", "SET",
		"key", key,
		"value", value,
	)

	err := l.store.SetValue(key, value)

	l.logger.Info(
		"response",
		"requestID", l.counter,
		"method", "SET",
		"key", key,
		"value", value,
		"err", err,
	)
	return err
}

func (l *LoggingKVStore) GetValue(key string) (string, error) {
	l.counter++
	l.logger.Info(
		"request ",
		"requestID", l.counter,
		"method", "GET",
		"key", key,
	)

	v, err := l.store.GetValue(key)
	l.logger.Info(
		"response",
		"requestID", l.counter,
		"method", "GET",
		"key", key,
		"value", v,
		"err", err,
	)

	return v, err
}

func (l *LoggingKVStore) DeleteValue(key string) error {
	l.counter++
	l.logger.Info(
		"request ",
		"requestID", l.counter,
		"method", "DELETE",
		"key", key,
	)

	err := l.store.DeleteValue(key)
	l.logger.Info(
		"response",
		"requestID", l.counter,
		"method", "DELETE",
		"key", key,
		"err", err,
	)

	return err
}
