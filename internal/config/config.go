package config

import (
	"io/ioutil"
	"os"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Rabbit struct {
		URL string `yaml:"url"`
	} `yaml:"rabbitmq"`
	DB struct {
		URL string `yaml:"url"`
	} `yaml:"database"`
	Workers   int    `yaml:"workers"`
	JWTSecret string `yaml:"jwt_secret"`
	HTTP      struct {
		Addr string `yaml:"addr"`
	} `yaml:"http"`
}

func Load(path string) (*Config, error) {
	cfg := &Config{}
	data, err := ioutil.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, err
	}
	if v := os.Getenv("RABBITMQ_URL"); v != "" {
		cfg.Rabbit.URL = v
	}
	if v := os.Getenv("DATABASE_URL"); v != "" {
		cfg.DB.URL = v
	}
	if v := os.Getenv("HTTP_ADDR"); v != "" {
		cfg.HTTP.Addr = v
	}
	if v := os.Getenv("JWT_SECRET"); v != "" {
		cfg.JWTSecret = v
	}
	return cfg, nil
}
