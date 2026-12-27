// Сервер SerNet: отдаёт папку с сайтом через ретранслятор.
package main

import (
	"bufio"
	"context"
	"flag"
	"io"
	"io/fs"
	"log"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/cersat/sernet/proto"
)

type session struct {
	conn   *websocket.Conn
	cipher *proto.Cipher
}

func (s *session) send(ctx context.Context, f proto.Frame) error {
	return s.conn.Write(ctx, websocket.MessageBinary, s.cipher.Seal(f))
}

type request struct {
	ack    chan struct{}
	cancel context.CancelFunc
}

func (s *session) serveFile(ctx context.Context, root *os.Root, id uint32, name string, ack chan struct{}) {
	fail := func(code byte) {
		s.send(ctx, proto.Frame{Type: proto.Error, ID: id, Data: []byte{code}})
	}
	// Root не даёт выйти за пределы папки, в том числе по симлинкам.
	name = strings.TrimPrefix(path.Clean("/"+name), "/")
	if name == "" {
		name = "."
	}
	info, err := root.Stat(name)
	if err == nil && info.IsDir() {
		name = path.Join(name, "index.html")
		info, err = root.Stat(name)
	}
	if err != nil || !info.Mode().IsRegular() {
		fail(proto.NoFile)
		return
	}
	file, err := root.Open(name)
	if err != nil {
		fail(proto.ReadFailed)
		return
	}
	defer file.Close()

	buf := make([]byte, proto.Chunk)
	inFlight := 0
	for {
		n, err := io.ReadFull(file, buf)
		if n > 0 {
			for inFlight >= proto.Window {
				select {
				case <-ack:
					inFlight--
				case <-ctx.Done():
					return
				}
			}
			if s.send(ctx, proto.Frame{Type: proto.Data, ID: id, Data: buf[:n]}) != nil {
				return
			}
			inFlight++
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			fail(proto.ReadFailed)
			return
		}
	}
	s.send(ctx, proto.Frame{Type: proto.End, ID: id})
}

func run(relay, name, key string, root *os.Root, push <-chan string) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dialCtx, dialCancel := context.WithTimeout(ctx, 20*time.Second)
	defer dialCancel()
	conn, resp, err := websocket.Dial(dialCtx, relay+"/serve?name="+name, nil)
	if err != nil {
		if resp != nil && resp.Body != nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 200))
			log.Printf("ретранслятор отказал: %s", strings.TrimSpace(string(body)))
		}
		return err
	}
	defer conn.CloseNow()
	conn.SetReadLimit(proto.MaxFrame)

	_, challenge, err := conn.Read(dialCtx)
	if err != nil {
		return err
	}
	c, err := proto.NewCipher(key, challenge, true)
	if err != nil {
		log.Fatal(err)
	}
	s := &session{conn, c}
	if err := s.send(ctx, proto.Frame{Type: proto.Hello}); err != nil {
		return err
	}

	// Ждём ответный Hello: он значит, что ключ подошёл.
	_, msg, err := conn.Read(dialCtx)
	if err != nil {
		return err
	}
	if f, err := c.Open(msg); err != nil || f.Type != proto.Hello {
		return io.ErrUnexpectedEOF
	}
	log.Printf("sernet://%s/ в сети", name)

	go func() {
		ping := time.NewTicker(time.Hour)
		defer ping.Stop()
		alive := time.NewTicker(30 * time.Second) // заметить пропавшую сеть
		defer alive.Stop()
		for {
			var f proto.Frame
			select {
			case <-ctx.Done():
				return
			case <-alive.C:
				pingCtx, stop := context.WithTimeout(ctx, 20*time.Second)
				err := conn.Ping(pingCtx)
				stop()
				if err != nil {
					cancel()
					return
				}
				continue
			case <-ping.C:
				f = proto.Frame{Type: proto.Ping}
			case line := <-push:
				f = proto.Frame{Type: proto.Push, Data: []byte(line)}
			}
			if s.send(ctx, f) != nil {
				cancel()
				return
			}
		}
	}()

	var mu sync.Mutex
	requests := map[uint32]request{}
	for {
		_, msg, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		f, err := c.Open(msg)
		if err != nil {
			return err
		}
		mu.Lock()
		switch f.Type {
		case proto.Get:
			reqCtx, stop := context.WithCancel(ctx)
			ack := make(chan struct{}, proto.Window)
			requests[f.ID] = request{ack, stop}
			go func(id uint32, file string) {
				s.serveFile(reqCtx, root, id, file, ack)
				stop()
				mu.Lock()
				delete(requests, id)
				mu.Unlock()
			}(f.ID, string(f.Data))
		case proto.Ack:
			if r, ok := requests[f.ID]; ok {
				select {
				case r.ack <- struct{}{}:
				default:
				}
			}
		case proto.Cancel:
			if r, ok := requests[f.ID]; ok {
				r.cancel()
			}
		}
		mu.Unlock()
	}
}

func main() {
	log.SetFlags(log.Ltime)
	relay := flag.String("relay", "wss://sernet.dar-site.uk", "адрес ретранслятора")
	name := flag.String("name", "", "имя сайта")
	keyFile := flag.String("key", "sernet.key", "файл с ключом")
	dir := flag.String("dir", "site", "папка с сайтом")
	flag.Parse()
	if *name == "" {
		log.Fatal("укажи имя: -name")
	}
	key, err := os.ReadFile(*keyFile)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := proto.NewCipher(string(key), nil, true); err != nil {
		log.Fatal(err)
	}
	root, err := os.OpenRoot(*dir)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := fs.Stat(root.FS(), "index.html"); err != nil {
		log.Print("в папке нет index.html")
	}
	log.Printf("SerNet сервер %s", proto.Version)

	// Каждая строка из консоли уходит всем подключённым клиентам.
	push := make(chan string)
	go func() {
		lines := bufio.NewScanner(os.Stdin)
		for lines.Scan() {
			push <- lines.Text() // без связи строка подождёт
		}
	}()

	for {
		if err := run(*relay, *name, string(key), root, push); err != nil {
			log.Printf("нет связи: %v", err)
		}
		time.Sleep(6 * time.Second) // дольше таймаута по IP
	}
}
