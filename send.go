package metrics

import (
	"context"
	_ "embed"
	"errors"
	"net"
	"strconv"
	"strings"
	"syscall"

	"github.com/gomodule/redigo/redis"
)

//go:embed write.lua
var writeSource string

var writeScript = redis.NewScript(4, writeSource)

// errLogin replaces a text that can name the user.
var errLogin = errors.New("Redis refused the login")

type entry struct {
	metric  *sharedMetric
	member  string
	sum     float64
	buckets []uint64
}

func (e *entry) arguments(unix int64) []any {
	m := e.metric
	arguments := []any{
		m.keys[0], m.keys[1], m.keys[2], m.keys[3], m.limit, unix, e.member, m.meta,
	}
	if e.buckets == nil {
		return append(arguments, e.member, number(e.sum))
	}
	arguments = append(arguments, `{"b":"sum","labelValues":`+e.member+"}", number(e.sum))
	for i, count := range e.buckets {
		if count > 0 {
			arguments = append(arguments, m.buckets[i]+e.member+"}", strconv.FormatUint(count, 10))
		}
	}
	return arguments
}

type status int

const (
	statusStored status = iota
	statusLimit
	statusDiffers
	statusLayout
	statusFailed
)

type outcome struct {
	status status
	reason string
}

type sender struct {
	address    address
	connection redis.Conn
}

func newSender(address address) *sender {
	return &sender{address: address}
}

func (s *sender) ready(ctx context.Context) error {
	old := s.connection != nil
	err := s.load(ctx)
	var refused redis.Error
	if old && err != nil && ctx.Err() == nil && !errors.As(err, &refused) {
		err = s.load(ctx)
	}
	if err != nil || s.connection == nil {
		return problem(ctx, err)
	}
	return nil
}

func (s *sender) load(ctx context.Context) error {
	if s.connection != nil {
		return s.use(ctx, writeScript.Load)
	}
	connection, err := redis.DialContext(ctx, "tcp", s.address.host)
	if err != nil {
		return err
	}
	s.connection = connection
	return s.use(ctx, func(connection redis.Conn) error {
		if err := s.login(connection); err != nil {
			return err
		}
		return writeScript.Load(connection)
	})
}

// login is not left to redigo, which does it on a goroutine of its own, where a panic ends the app.
func (s *sender) login(connection redis.Conn) error {
	if s.address.password != "" {
		login := []any{s.address.password}
		if s.address.username != "" {
			login = []any{s.address.username, s.address.password}
		}
		_, err := connection.Do("AUTH", login...)
		var refused redis.Error
		if errors.As(err, &refused) && strings.HasPrefix(string(refused), "ERR ") {
			return errLogin
		}
		if err != nil {
			return err
		}
	}
	if s.address.database != 0 {
		_, err := connection.Do("SELECT", s.address.database)
		return err
	}
	return nil
}

// send is never repeated: after an error nobody knows which entries Redis stored.
func (s *sender) send(ctx context.Context, entries []entry, unix int64) ([]outcome, error) {
	outcomes := make([]outcome, len(entries))
	err := s.use(ctx, func(connection redis.Conn) error {
		for i := range entries {
			if err := writeScript.SendHash(connection, entries[i].arguments(unix)...); err != nil {
				return err
			}
		}
		replies, err := redis.Values(connection.Do(""))
		if err != nil {
			return err
		}
		for i, reply := range replies {
			if outcomes[i], err = readOutcome(reply); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, problem(ctx, err)
	}
	return outcomes, nil
}

// use ends work by closing the connection, because redigo's deadlines start again with every call.
func (s *sender) use(ctx context.Context, work func(redis.Conn) error) error {
	connection := s.connection
	stop := context.AfterFunc(ctx, func() { connection.Close() })
	err := work(connection)
	if !stop() || err != nil {
		s.close()
	}
	return err
}

func (s *sender) close() {
	if s.connection != nil {
		s.connection.Close()
		s.connection = nil
	}
}

func readOutcome(reply any) (outcome, error) {
	switch reply := reply.(type) {
	case int64:
		switch reply {
		case 1:
			return outcome{status: statusStored}, nil
		case 0:
			return outcome{status: statusLimit}, nil
		case -1:
			return outcome{status: statusDiffers}, nil
		}
	case redis.Error:
		return outcome{statusFailed, answer(string(reply))}, nil
	case []any:
		if len(reply) != 2 {
			break
		}
		text, _ := reply[1].([]byte)
		switch reply[0] {
		case int64(-2):
			return outcome{statusLayout, "the store has layout version [" + clean(string(text)) +
				"], which this version of go-metrics does not support"}, nil
		case int64(-3):
			return outcome{statusLayout, "could not read the layout version: " + answer(string(text))}, nil
		}
	}
	return outcome{}, errors.New("unexpected answer")
}

// problem leaves out the text of err, which can contain the address.
func problem(ctx context.Context, err error) error {
	var (
		refused redis.Error
		network net.Error
		lookup  *net.DNSError
		number  syscall.Errno
	)
	switch {
	case ctx.Err() != nil, errors.As(err, &network) && network.Timeout():
		return errors.New("Redis did not answer in time")
	case errors.Is(err, errLogin):
		return errLogin
	case errors.As(err, &refused):
		return errors.New(answer(string(refused)))
	case errors.As(err, &lookup):
		return errors.New("the Redis host was not found")
	case errors.As(err, &number):
		return errors.New(number.Error())
	default:
		return errors.New("the connection to Redis failed")
	}
}

// answer hides the user name and the arguments that Redis repeats in some errors.
func answer(text string) string {
	text, _, _ = strings.Cut(text, ", with args")
	if strings.Contains(text, "permission") || strings.Contains(text, "The user executing") {
		text = "the user has no permission for a command or key"
	} else if !strings.HasPrefix(text, "ERR ") {
		text, _, _ = strings.Cut(text, " ")
	}
	return "Redis answered: " + strings.TrimRight(text, " ")
}
