package main

import (
	"fmt"
	"log"
	"math/rand"
	"net"
	"sync"
	"time"
)

// Поговороки
var proverbs = []string{
	"Don't communicate by sharing memory, share memory by communicating.",
	"Concurrency is not parallelism.",
	"Channels orchestrate; mutexes serialize.",
	"The bigger the interface, the weaker the abstraction.",
	"Make the zero value useful.",
	"interface{} says nothing.",
	"Gofmt's style is no one's favorite, yet gofmt is everyone's favorite.",
	"A little copying is better than a little dependency.",
	"Syscall must always be guarded with build tags.",
	"Cgo must always be guarded with build tags.",
	"Cgo is not Go.",
	"With the unsafe package there are no guarantees.",
	"Clear is better than clever.",
	"Reflection is never clear.",
	"Errors are values.",
	"Don't just check errors, handle them gracefully.",
	"Design the architecture, name the components, document the details.",
	"Documentation is for users.",
	"Don't panic.",
}

// proverbGenerator создаёт канал и отправляет в него поговорки с интервалом
func proverbGenerator(interval time.Duration, r *rand.Rand) <-chan string {
	out := make(chan string)
	go func() {
		defer close(out)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for range ticker.C {
			proverb := proverbs[r.Intn(len(proverbs))]
			timestamp := time.Now().Format("15:04:05")
			out <- fmt.Sprintf("[%s] %s\n", timestamp, proverb)
		}
	}()
	return out
}

// handleClient обрабатывает подключение клиента
func handleClient(conn net.Conn, wg *sync.WaitGroup) {
	defer wg.Done()
	defer conn.Close()

	localAddr := conn.RemoteAddr().String()
	log.Printf("Клиент подключился: %s", localAddr)

	// Отправляем приветственное сообщение
	fmt.Fprintf(conn, "Welcome to Go Proverbs Server!\n")
	fmt.Fprintf(conn, "Новая поговорка будет приходить каждые 3 секунды.\n")
	fmt.Fprintf(conn, "Соединение активно. Нажмите Ctrl+] затем 'quit' для выхода.\n\n")

	// Создаём поток поговорок для этого клиента
	// Отдельный rand для потокобезопасности
	clientRand := rand.New(rand.NewSource(time.Now().UnixNano()))
	proverbStream := proverbGenerator(3*time.Second, clientRand)

	// Идиоматичный for-range для чтения из канала
	// Соединение закроется только при ошибке записи или отключении клиента
	for msg := range proverbStream {
		_, err := conn.Write([]byte(msg))
		if err != nil {
			log.Printf("Ошибка записи для %s: %v", localAddr, err)
			return
		}
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())

	ln, err := net.Listen("tcp", ":9090")
	if err != nil {
		log.Fatalf("Не удалось запустить сервер: %v", err)
	}
	defer ln.Close()

	log.Printf("Go Proverbs Server запущен на порту 9090")
	log.Printf("Подключайтесь: telnet localhost 9090")

	var wg sync.WaitGroup

	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("Ошибка принятия соединения: %v", err)
			continue
		}

		wg.Add(1)
		go handleClient(conn, &wg)
	}
}
