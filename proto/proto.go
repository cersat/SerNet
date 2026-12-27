// Package proto описывает протокол SerNet.
//
// Один кадр = одно бинарное сообщение WebSocket: тип (1 байт), номер запроса
// (4 байта, big-endian), данные. Между сервером и ретранслятором кадр целиком
// зашифрован AES-256-GCM ключом имени, между ретранслятором и клиентом — нет
// (там только TLS).
package proto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strings"
)

const Version = "0.0.1"

const (
	Hello  byte = 1 // сервер -> ретранслятор: ключ подошёл
	Ping   byte = 2 // сервер -> ретранслятор: раз в час, имя занято
	Get    byte = 3 // запрос, данные = путь
	Data   byte = 4 // кусок файла
	End    byte = 5 // файл передан
	Error  byte = 6 // данные = 1 байт кода
	Ack    byte = 7 // ретранслятор -> сервер: кусок ушёл клиенту
	Cancel byte = 8 // ретранслятор -> сервер: запрос больше не нужен
	Push   byte = 9 // сервер сам шлёт сообщение всем клиентам
)

// Коды ошибок (в hex): первая цифра — чья ошибка, вторая — какая.
// 1x сервер, 2x клиент, 3x ретранслятор.
const (
	BadKey     byte = 0x11
	ReadFailed byte = 0x12

	NoName     byte = 0x21
	NoFile     byte = 0x22
	BadRequest byte = 0x23

	Timeout byte = 0x31
	Offline byte = 0x32
	Blocked byte = 0x33
	Busy    byte = 0x34
)

var texts = map[byte]string{
	BadKey:     "неверный ключ",
	ReadFailed: "сервер не смог прочитать файл",
	NoName:     "нет такого имени",
	NoFile:     "нет такого файла",
	BadRequest: "неверный запрос",
	Timeout:    "сервер не ответил вовремя",
	Offline:    "сервер не в сети",
	Blocked:    "IP на таймауте",
	Busy:       "слишком много запросов сразу",
}

// Describe превращает код в строку вида "22: нет такого файла".
func Describe(code byte) string {
	text, ok := texts[code]
	if !ok {
		text = "неизвестная ошибка"
	}
	return hex.EncodeToString([]byte{code}) + ": " + text
}

const (
	Chunk    = 64 * 1024
	Window   = 8           // кусков без подтверждения на один запрос
	MaxFrame = Chunk + 128 // с запасом на заголовок и шифрование
	Nonce    = 16          // размер вызова от ретранслятора
)

type Frame struct {
	Type byte
	ID   uint32
	Data []byte
}

func (f Frame) Bytes() []byte {
	b := make([]byte, 5+len(f.Data))
	b[0] = f.Type
	binary.BigEndian.PutUint32(b[1:], f.ID)
	copy(b[5:], f.Data)
	return b
}

func Parse(b []byte) (Frame, error) {
	if len(b) < 5 {
		return Frame{}, errors.New("короткий кадр")
	}
	return Frame{b[0], binary.BigEndian.Uint32(b[1:]), b[5:]}, nil
}

// Cipher шифрует кадры одного соединения. Вызов ретранслятора и направление
// входят в проверяемые данные, поэтому перехваченный кадр нельзя переиграть
// в другом соединении или отправить обратно.
type Cipher struct {
	aead      cipher.AEAD
	send, get []byte
}

func NewCipher(keyHex string, challenge []byte, isServer bool) (*Cipher, error) {
	key, err := hex.DecodeString(strings.TrimSpace(keyHex))
	if err != nil || len(key) != 32 {
		return nil, errors.New("ключ должен быть из 64 hex-символов")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	up := append([]byte("S"), challenge...)
	down := append([]byte("R"), challenge...)
	if isServer {
		return &Cipher{aead, up, down}, nil
	}
	return &Cipher{aead, down, up}, nil
}

func (c *Cipher) Seal(f Frame) []byte {
	nonce := make([]byte, c.aead.NonceSize())
	rand.Read(nonce)
	return c.aead.Seal(nonce, nonce, f.Bytes(), c.send)
}

func (c *Cipher) Open(b []byte) (Frame, error) {
	n := c.aead.NonceSize()
	if len(b) < n {
		return Frame{}, errors.New("короткий кадр")
	}
	plain, err := c.aead.Open(nil, b[:n], b[n:], c.get)
	if err != nil {
		return Frame{}, err
	}
	return Parse(plain)
}
