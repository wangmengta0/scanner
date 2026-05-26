package config

import (
	"os"

	"gopkg.in/yaml.v3"
)

type AppConfig struct {
	Server ServerConfig `yaml:"server"`
	Kafka  KafkaConfig  `yaml:"kafka"`
	Redis  RedisConfig  `yaml:"redis"`
	Task   TaskConfig   `yaml:"task"`
}

type ServerConfig struct {
	Port int `yaml:"port"`
}

type KafkaConfig struct {
	Brokers      string `yaml:"brokers"`
	TopicTasks   string `yaml:"topic_tasks"`
	TopicResults string `yaml:"topic_results"`
	GroupID      string `yaml:"group_id"`
}

type RedisConfig struct {
	Addr     string `yaml:"addr"`
	Password string `yaml:"password"`
	DB       int    `yaml:"db"`
}

type TaskConfig struct {
	Target string `yaml:"target"`
	Ports  string `yaml:"ports"`
	Rate   int    `yaml:"rate"`
}

// LoadConfig 读取 YAML 配置
func LoadConfig(path string) (*AppConfig, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var cfg AppConfig
	decoder := yaml.NewDecoder(file)
	if err := decoder.Decode(&cfg); err != nil {
		return nil, err
	}

	return &cfg, nil
}

// SaveConfig 将内存中的参数回写到 YAML
func SaveConfig(path string, cfg *AppConfig) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	defer file.Close()

	encoder := yaml.NewEncoder(file)
	encoder.SetIndent(2)
	defer encoder.Close()

	return encoder.Encode(cfg)
}
