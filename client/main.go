// Консольный клиент SerNet.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/cersat/sernet/proto"
)

func main() {
	log.SetFlags(0)
	relay := flag.String("relay", "wss://sernet.dar-site.uk", "адрес ретранслятора")
	out := flag.String("o", "", "сохранить в файл вместо вывода на экран")
	listen := flag.Bool("listen", false, "после загрузки ждать сообщения от сервера")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "SerNet клиент %s\nsernet-client [флаги] sernet://имя/путь\n", proto.Version)
		flag.PrintDefaults()
	}
	flag.Parse()
	u, err := url.Parse(flag.Arg(0))
	if flag.NArg() != 1 || err != nil || u.Scheme != "sernet" || u.Host == "" {
		flag.Usage()
		os.Exit(2)
	}
	if err := fetch(*relay, u, *out, *listen); err != nil {
		log.Fatal(err)
	}
}

func fetch(relay string, u *url.URL, out string, listen bool) (err error) {
	ctx := context.Background()
	dialCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	conn, resp, err := websocket.Dial(dialCtx, relay+"/client?name="+url.QueryEscape(u.Host), nil)
	if err != nil {
		if resp != nil && resp.Body != nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 200))
			return fmt.Errorf("%s", strings.TrimSpace(string(body)))
		}
		return err
	}
	defer conn.CloseNow()
	conn.SetReadLimit(proto.MaxFrame)

	get := proto.Frame{Type: proto.Get, ID: 1, Data: []byte(u.Path)}
	if err := conn.Write(ctx, websocket.MessageBinary, get.Bytes()); err != nil {
		return err
	}

	// Пишем во временный файл, чтобы обрыв не оставил половину файла.
	var w io.Writer = os.Stdout
	var tmp *os.File
	if out != "" {
		tmp, err = os.Create(out + ".part")
		if err != nil {
			return err
		}
		w = tmp
		defer func() {
			if tmp != nil {
				tmp.Close()
				os.Remove(out + ".part")
			}
		}()
	}

	for {
		_, msg, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		f, err := proto.Parse(msg)
		if err != nil {
			return err
		}
		switch f.Type {
		case proto.Data:
			if _, err := w.Write(f.Data); err != nil {
				return err
			}
		case proto.End:
			if tmp != nil {
				if err := tmp.Close(); err != nil {
					return err
				}
				if err := os.Rename(out+".part", out); err != nil {
					return err
				}
				tmp = nil
			}
			if !listen {
				conn.Close(websocket.StatusNormalClosure, "")
				return nil
			}
		case proto.Error:
			if len(f.Data) != 1 {
				return fmt.Errorf("неверный кадр ошибки")
			}
			return fmt.Errorf("%s", proto.Describe(f.Data[0]))
		case proto.Push:
			if listen {
				fmt.Fprintf(os.Stderr, "> %q\n", f.Data)
			}
		}
	}
}
