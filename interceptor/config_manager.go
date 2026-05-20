package interceptor

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

type RateLimitMethodDynamicConfig struct {
	Capacity   int64  `json:"capacity"`
	RefillRate string `json:"refillRate"`
	RefillAmt  int64  `json:"refillAmt"`
}

type RateLimitDynamicConfig struct {
	DefaultCapacity   int64                               `json:"defaultCapacity"`
	DefaultRefillRate string                              `json:"defaultRefillRate"`
	DefaultRefillAmt  int64                               `json:"defaultRefillAmt"`
	MethodOverrides   map[string]RateLimitMethodDynamicConfig `json:"methodOverrides,omitempty"`
}

type CircuitBreakerDynamicConfig struct {
	ErrorThreshold      float64 `json:"errorThreshold"`
	MinRequests         int     `json:"minRequests"`
	WindowSize          int     `json:"windowSize"`
	OpenTimeout         string  `json:"openTimeout"`
	HalfOpenMaxRequests int     `json:"halfOpenMaxRequests"`
}

type DynamicConfig struct {
	RateLimit      *RateLimitDynamicConfig      `json:"rateLimit,omitempty"`
	CircuitBreaker *CircuitBreakerDynamicConfig `json:"circuitBreaker,omitempty"`
}

type ConfigChangeListener func(oldCfg, newCfg *DynamicConfig)

type ConfigManager struct {
	etcdClient     *clientv3.Client
	configKey      string
	currentConfig  *DynamicConfig
	configMu       sync.RWMutex
	listeners      []ConfigChangeListener
	listenerMu     sync.RWMutex
	ctx            context.Context
	cancel         context.CancelFunc
}

type ConfigManagerOptions struct {
	EtcdEndpoints []string
	EtcdUsername  string
	EtcdPassword  string
	ConfigKey     string
	DialTimeout   time.Duration
}

func NewConfigManager(opts ConfigManagerOptions) (*ConfigManager, error) {
	if opts.DialTimeout == 0 {
		opts.DialTimeout = 5 * time.Second
	}
	if opts.ConfigKey == "" {
		opts.ConfigKey = "/grpc/interceptor/config"
	}

	client, err := clientv3.New(clientv3.Config{
		Endpoints:   opts.EtcdEndpoints,
		Username:    opts.EtcdUsername,
		Password:    opts.EtcdPassword,
		DialTimeout: opts.DialTimeout,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create etcd client: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	cm := &ConfigManager{
		etcdClient:    client,
		configKey:     opts.ConfigKey,
		currentConfig: &DynamicConfig{},
		ctx:           ctx,
		cancel:        cancel,
	}

	if err := cm.loadInitialConfig(); err != nil {
		log.Printf("Warning: failed to load initial config from etcd: %v, using defaults", err)
	}

	go cm.watchConfig()

	return cm, nil
}

func (cm *ConfigManager) loadInitialConfig() error {
	ctx, cancel := context.WithTimeout(cm.ctx, 5*time.Second)
	defer cancel()

	resp, err := cm.etcdClient.Get(ctx, cm.configKey)
	if err != nil {
		return err
	}

	if len(resp.Kvs) == 0 {
		log.Printf("No existing config found at %s, using defaults", cm.configKey)
		return nil
	}

	var cfg DynamicConfig
	if err := json.Unmarshal(resp.Kvs[0].Value, &cfg); err != nil {
		return fmt.Errorf("failed to parse config: %w", err)
	}

	cm.configMu.Lock()
	cm.currentConfig = &cfg
	cm.configMu.Unlock()

	log.Printf("Loaded initial config from etcd: %+v", cfg)
	return nil
}

func (cm *ConfigManager) watchConfig() {
	watchChan := cm.etcdClient.Watch(cm.ctx, cm.configKey)

	for watchResp := range watchChan {
		for _, event := range watchResp.Events {
			var newCfg DynamicConfig

			if event.Type == clientv3.EventTypeDelete {
				log.Printf("Config at %s was deleted, resetting to defaults", cm.configKey)
				newCfg = DynamicConfig{}
			} else {
				if err := json.Unmarshal(event.Kv.Value, &newCfg); err != nil {
					log.Printf("Error parsing config update: %v", err)
					continue
				}
				log.Printf("Config updated at %s: %+v", cm.configKey, newCfg)
			}

			cm.configMu.RLock()
			oldCfg := cm.currentConfig
			cm.configMu.RUnlock()

			cm.configMu.Lock()
			cm.currentConfig = &newCfg
			cm.configMu.Unlock()

			cm.notifyListeners(oldCfg, &newCfg)
		}
	}
}

func (cm *ConfigManager) GetConfig() *DynamicConfig {
	cm.configMu.RLock()
	defer cm.configMu.RUnlock()
	return cm.currentConfig
}

func (cm *ConfigManager) AddListener(listener ConfigChangeListener) {
	cm.listenerMu.Lock()
	defer cm.listenerMu.Unlock()
	cm.listeners = append(cm.listeners, listener)
}

func (cm *ConfigManager) notifyListeners(oldCfg, newCfg *DynamicConfig) {
	cm.listenerMu.RLock()
	listeners := make([]ConfigChangeListener, len(cm.listeners))
	copy(listeners, cm.listeners)
	cm.listenerMu.RUnlock()

	for _, listener := range listeners {
		func(l ConfigChangeListener) {
			defer func() {
				if r := recover(); r != nil {
					log.Printf("Recovered from panic in config listener: %v", r)
				}
			}()
			l(oldCfg, newCfg)
		}(listener)
	}
}

func (cm *ConfigManager) UpdateConfig(ctx context.Context, cfg *DynamicConfig) error {
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal config: %w", err)
	}

	_, err = cm.etcdClient.Put(ctx, cm.configKey, string(data))
	if err != nil {
		return fmt.Errorf("failed to put config to etcd: %w", err)
	}

	return nil
}

func (cm *ConfigManager) Close() error {
	cm.cancel()
	if cm.etcdClient != nil {
		return cm.etcdClient.Close()
	}
	return nil
}

func ParseDuration(s string, defaultVal time.Duration) time.Duration {
	if s == "" {
		return defaultVal
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		log.Printf("Warning: failed to parse duration '%s': %v, using default %v", s, err, defaultVal)
		return defaultVal
	}
	return d
}

func (rlc *RateLimitDynamicConfig) ToRateLimitConfig() RateLimitConfig {
	cfg := RateLimitConfig{
		DefaultCapacity:   rlc.DefaultCapacity,
		DefaultRefillRate: ParseDuration(rlc.DefaultRefillRate, 1*time.Second),
		DefaultRefillAmt:  rlc.DefaultRefillAmt,
		MethodOverrides:   make(map[string]RateLimitMethodConfig),
	}

	if rlc.DefaultCapacity == 0 {
		cfg.DefaultCapacity = 10
	}
	if cfg.DefaultRefillRate == 0 {
		cfg.DefaultRefillRate = 1 * time.Second
	}
	if cfg.DefaultRefillAmt == 0 {
		cfg.DefaultRefillAmt = 10
	}

	for method, mcfg := range rlc.MethodOverrides {
		cfg.MethodOverrides[method] = RateLimitMethodConfig{
			Capacity:   mcfg.Capacity,
			RefillRate: ParseDuration(mcfg.RefillRate, 1*time.Second),
			RefillAmt:  mcfg.RefillAmt,
		}
	}

	return cfg
}

func (cbc *CircuitBreakerDynamicConfig) ToCircuitBreakerConfig() CircuitBreakerConfig {
	cfg := CircuitBreakerConfig{
		ErrorThreshold:      cbc.ErrorThreshold,
		MinRequests:         cbc.MinRequests,
		WindowSize:          cbc.WindowSize,
		OpenTimeout:         ParseDuration(cbc.OpenTimeout, 30*time.Second),
		HalfOpenMaxRequests: cbc.HalfOpenMaxRequests,
	}

	if cfg.ErrorThreshold <= 0 || cfg.ErrorThreshold > 1 {
		cfg.ErrorThreshold = 0.5
	}
	if cfg.MinRequests <= 0 {
		cfg.MinRequests = 10
	}
	if cfg.WindowSize <= 0 {
		cfg.WindowSize = 20
	}
	if cfg.OpenTimeout <= 0 {
		cfg.OpenTimeout = 30 * time.Second
	}
	if cfg.HalfOpenMaxRequests <= 0 {
		cfg.HalfOpenMaxRequests = 5
	}

	return cfg
}
