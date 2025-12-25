package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

type DuplicateFinder interface {
	FindDuplicates(dir string, workers int) map[string][]string
}

type NameSizeFinder struct{}

func (f *NameSizeFinder) FindDuplicates(dir string, workers int) map[string][]string {
	return findDuplicates(dir, workers, func(path string) (string, error) {
		info, err := os.Stat(path)
		if err != nil {
			return "", err
		}
		name := filepath.Base(path)
		size := info.Size()
		key := fmt.Sprintf("%s_%d", name, size)
		return key, nil
	})
}

func findDuplicates(dir string, workers int, keyFunc func(string) (string, error)) map[string][]string {
	duplicates := make(map[string][]string)
	var mu sync.Mutex
	var wg sync.WaitGroup
	var processed int64
	paths := make(chan string, 100)

	go func() {
		defer close(paths)
		filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
			if err != nil {
				log.Printf("Ошибка при обходе: %v", err)
				return nil
			}
			if !info.IsDir() {
				paths <- path
			}
			return nil
		})
	}()

	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			fmt.Printf("Обработано файлов: %d...\n", atomic.LoadInt64(&processed))
		}
	}()

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for path := range paths {
				key, err := keyFunc(path)
				if err != nil {
					log.Printf("Ошибка при обработке файла %s: %v", path, err)
					continue
				}
				atomic.AddInt64(&processed, 1)
				mu.Lock()
				duplicates[key] = append(duplicates[key], path)
				mu.Unlock()
			}
		}()
	}

	wg.Wait()
	return duplicates
}

func main() {
	var dir string
	var workers int
	flag.StringVar(&dir, "dir", "", "Путь к директории")
	flag.IntVar(&workers, "workers", 5, "Количество воркеров")
	flag.Parse()

	if dir == "" {
		log.Fatal("Не указан путь к директории. Используйте -dir")
	}

	finder := &NameSizeFinder{}
	duplicates := finder.FindDuplicates(dir, workers)

	fmt.Printf("Всего обработано файлов: %d\n", len(duplicates))
	fmt.Println("Подозрительные группы дубликатов:")
	for key, files := range duplicates {
		if len(files) > 1 {
			fmt.Printf("Ключ: %s\n", key)
			for _, file := range files {
				fmt.Printf("  %s\n", file)
			}
			fmt.Println()
		}
	}
}
