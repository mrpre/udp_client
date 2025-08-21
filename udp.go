package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

var (
	totalBytes    uint64
	totalPackets  uint64
	errorCount    uint64
	threadsReady  int32
)

// get port range from proc
func getSystemPortRange() (min, max int) {
	file, err := os.Open("/proc/sys/net/ipv4/ip_local_port_range")
	if err != nil {
		return 32768, 60999
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	if scanner.Scan() {
		parts := strings.Fields(scanner.Text())
		if len(parts) >= 2 {
			min, _ = strconv.Atoi(parts[0])
			max, _ = strconv.Atoi(parts[1])
			return
		}
	}
	return 32768, 60999
}

// go thread
type worker struct {
	id          int
	startPort   int
	endPort     int
	targetAddr  *net.UDPAddr
	packet      []byte
	writesPerSocket int
}

func (w *worker) run() {
	runtime.LockOSThread() // bind
	defer runtime.UnlockOSThread()

	atomic.AddInt32(&threadsReady, 1)
	defer atomic.AddInt32(&threadsReady, -1)

	portRange := w.endPort - w.startPort + 1
	randSrc := rand.New(rand.NewSource(time.Now().UnixNano()))

	for {
		// get port
		localPort := randSrc.Intn(portRange) + w.startPort
		localAddr, err := net.ResolveUDPAddr("udp", fmt.Sprintf(":%d", localPort))
		if err != nil {
			atomic.AddUint64(&errorCount, 1)
			log.Printf("[Thread-%d] parse port fail: %v", w.id, err)
			continue
		}

		// create udp socket
		conn, err := net.DialUDP("udp", localAddr, w.targetAddr)
		if err != nil {
			atomic.AddUint64(&errorCount, 1)
			log.Printf("[Thread-%d] create udp socket: %v", w.id, err)
			continue
		}

		// send N times
		for i := 0; i < w.writesPerSocket; i++ {
			n, err := conn.Write(w.packet)
			if err != nil {
				atomic.AddUint64(&errorCount, 1)
				log.Printf("[Thread-%d] send fail: %v", w.id, err)
				break
			}
			atomic.AddUint64(&totalBytes, uint64(n))
			atomic.AddUint64(&totalPackets, 1)
		}
		conn.Close()
	}
}

func main() {
	// parse param
	targetIP := flag.String("ip", "", "dst ip")
	targetPort := flag.Int("port", 0, "dst port")
	packetSize := flag.Int("size", 1024, "length per write")
	threads := flag.Int("threads", runtime.NumCPU(), "thread nums")
	writesPerSocket := flag.Int("writes", 10, "write times per socket")
	flag.Parse()

	if *targetIP == "" || *targetPort == 0 {
		flag.Usage()
		os.Exit(1)
	}

	minPort, maxPort := getSystemPortRange()
	portRange := maxPort - minPort + 1
	portsPerThread := portRange / *threads

	log.Printf("port range: %d-%d | thread: %d | port used per thread: %d",
		minPort, maxPort, *threads, portsPerThread)

	// random data
	data := make([]byte, *packetSize)
	rand.Seed(time.Now().UnixNano())
	rand.Read(data)

	// parse dst ip
	targetAddr, err := net.ResolveUDPAddr("udp", fmt.Sprintf("%s:%d", *targetIP, *targetPort))
	if err != nil {
		log.Fatalf("parse dst ip: %v", err)
	}

	// start thread
	for i := 0; i < *threads; i++ {
		startPort := minPort + i*portsPerThread
		endPort := startPort + portsPerThread - 1
		if i == *threads-1 {
			endPort = maxPort // remain port used by last thread
		}

		w := worker{
			id:          i + 1,
			startPort:   startPort,
			endPort:     endPort,
			targetAddr:  targetAddr,
			packet:      data,
			writesPerSocket: *writesPerSocket,
		}
		go w.run()
	}

	// wait thread success
	for atomic.LoadInt32(&threadsReady) < int32(*threads) {
		time.Sleep(100 * time.Millisecond)
	}

	// output
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	var lastBytes uint64
	var lastPackets uint64
	startTime := time.Now()

	for range ticker.C {
		bytes := atomic.LoadUint64(&totalBytes)
		packets := atomic.LoadUint64(&totalPackets)
		errors := atomic.LoadUint64(&errorCount)

		deltaBytes := bytes - lastBytes
		deltaPackets := packets - lastPackets

		log.Printf(
			"speed: %s/s | pps: %d/s | total: %s | err: %d | time: %s",
			formatBytes(deltaBytes),
			deltaPackets,
			formatBytes(bytes),
			errors,
			time.Since(startTime).Round(time.Second),
		)

		lastBytes = bytes
		lastPackets = packets
	}
}

func formatBytes(b uint64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := uint64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(b)/float64(div), "KMGTPE"[exp])
}
