package main

import (
	"log"
	"os"
	"strings"
	"time"

	"github.com/hpcloud/tail"
	"gopkg.in/yaml.v3"
)

type BatchConfig struct {
	Name                string `yaml:"name"`
	LogDir              string `yaml:"logDir"`              // 단일 로그 파일 경로
	HealthCheckInterval int    `yaml:"healthCheckInterval"` // 초 단위
}

type Config struct {
	Batches []BatchConfig `yaml:"batches"`
}

// ------------------ 설정 로드 ------------------
func loadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, err
	}

	return &cfg, nil
}

// ------------------ 로그 처리 ------------------
func processLine(batchName, filePath, line string) {
	log.Printf("[%s][%s] %s", batchName, filePath, line)

	if strings.Contains(line, "ERROR") {
		log.Printf("[ALERT][%s][%s] 에러 발견: %s", batchName, filePath, line)
		// 필요 시 알림 로직 추가
	}
}

// ------------------ 단일 파일 모니터링 ------------------
func monitorFile(batchName, filePath string, intervalSec int) {
	t, err := tail.TailFile(filePath, tail.Config{
		Follow:   true,
		ReOpen:   true,
		Location: &tail.SeekInfo{Offset: 0, Whence: 2}, // 파일 끝부터 읽기
	})
	if err != nil {
		log.Printf("[%s] 파일 열기 실패: %s, err=%v", batchName, filePath, err)
		return
	}

	go func() {
		lastLogTime := time.Now()
		ticker := time.NewTicker(time.Duration(intervalSec) * time.Second)
		defer ticker.Stop()

		for {
			select {
			case line, ok := <-t.Lines:
				if !ok {
					log.Printf("[%s][%s] tail 종료됨", batchName, filePath)
					return
				}
				processLine(batchName, filePath, line.Text)
				lastLogTime = time.Now()
			case <-ticker.C:
				if time.Since(lastLogTime) > time.Duration(intervalSec)*time.Second {
					log.Printf("[WARNING][%s][%s] 지난 %d초 동안 로그가 없습니다!", batchName, filePath, intervalSec)
				}
			}
		}
	}()
}

// ------------------ 메인 ------------------
func main() {
	cfg, err := loadConfig("config.yml")
	if err != nil {
		log.Fatalf("설정 파일 로드 실패: %v", err)
	}

	for _, batch := range cfg.Batches {
		if _, err := os.Stat(batch.LogDir); os.IsNotExist(err) {
			log.Printf("[%s] 파일이 존재하지 않습니다: %s", batch.Name, batch.LogDir)
			continue
		}
		go monitorFile(batch.Name, batch.LogDir, batch.HealthCheckInterval)
	}

	log.Println("[START] 배치 로그 모니터링 시작")
	select {} // 메인 루틴 종료 방지
}
