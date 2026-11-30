package server

import (
	"sync"
	"time"

	"github.com/tidwall/tile38/internal/collection"
	"github.com/tidwall/tile38/internal/log"
	"github.com/tidwall/tile38/internal/object"
)

// backgroundExpiring deletes expired items from the database.
// It processes a bounded batch and releases the write lock before waiting for
// the next run so that normal writes can be interleaved.
func (s *Server) backgroundExpiring(wg *sync.WaitGroup) {
	defer wg.Done()
	for !s.stopServer.Load() {
		now := time.Now()
		delay := s.config.expireDelay()
		batch := s.config.expireBatch()
		if batch < 1 {
			batch = defaultExpireBatch
		}
		s.mu.LockLowPriority()
		if s.stopServer.Load() {
			s.mu.Unlock()
			return
		}
		s.backgroundExpireObjects(now, batch)
		s.backgroundExpireHooks(now, batch)
		s.mu.Unlock()
		s.sleepExpireInterval(delay)
	}
}

func (s *Server) sleepExpireInterval(delay time.Duration) {
	deadline := time.Now().Add(delay)
	for !s.stopServer.Load() {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return
		}
		if remaining > 200*time.Millisecond {
			remaining = 200 * time.Millisecond
		}
		time.Sleep(remaining)
	}
}

func (s *Server) backgroundExpireObjects(now time.Time, limit int) int {
	if limit < 1 {
		return 0
	}
	nano := now.UnixNano()
	capacity := limit
	if capacity > 1024 {
		capacity = 1024
	}
	msgs := make([]*Message, 0, capacity)
	s.cols.Scan(func(key string, col *collection.Collection) bool {
		col.ScanExpires(func(o *object.Object) bool {
			if nano < o.Expires() {
				return false
			}
			s.statsExpired.Add(1)
			msgs = append(msgs, &Message{Args: []string{"del", key, o.ID()}})
			return len(msgs) < limit
		})
		return len(msgs) < limit
	})
	for _, msg := range msgs {
		_, d, err := s.cmdDEL(msg)
		if err != nil {
			log.Fatal(err)
		}
		if err := s.writeAOF(msg.Args, &d); err != nil {
			log.Fatal(err)
		}
	}
	if len(msgs) > 0 {
		log.Debugf("Expired %d objects\n", len(msgs))
	}
	return len(msgs)
}

func (s *Server) backgroundExpireHooks(now time.Time, limit int) int {
	if limit < 1 {
		return 0
	}
	capacity := limit
	if capacity > 1024 {
		capacity = 1024
	}
	msgs := make([]*Message, 0, capacity)
	s.hookExpires.Ascend(nil, func(v interface{}) bool {
		h := v.(*Hook)
		if h.expires.After(now) {
			return false
		}
		msg := &Message{}
		if h.channel {
			msg.Args = []string{"delchan", h.Name}
		} else {
			msg.Args = []string{"delhook", h.Name}
		}
		msgs = append(msgs, msg)
		return len(msgs) < limit
	})

	for _, msg := range msgs {
		_, d, err := s.cmdDelHook(msg)
		if err != nil {
			log.Fatal(err)
		}
		if err := s.writeAOF(msg.Args, &d); err != nil {
			log.Fatal(err)
		}
	}
	if len(msgs) > 0 {
		log.Debugf("Expired %d hooks\n", len(msgs))
	}
	return len(msgs)
}
